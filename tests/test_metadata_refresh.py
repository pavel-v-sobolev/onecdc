"""Плановое и внеплановое обновление метаданных без живой 1С."""

from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from threading import Barrier

import pytest
from sqlalchemy import select

from conftest import TEST_QUEUE_GUID
from onecdc import Replicator
from onecdc.data_reader import DataReader, SourceTypeError
from onecdc.metadata_reader import MetadataObject, MetadataReader
from onecdc.replicator import PARSE_FAILURE_LIMIT

OWNER = 'Document_Test'
PART = OWNER + '_Rows'
REF = '11111111-2222-3333-4444-555555555555'


def _schema(kind, name=OWNER):
    return MetadataObject(name, {'Ref_Key': 'Guid', 'Value': kind}, {'Ref_Key': 'Guid'},
                          is_table_part=name == PART)


def _entry(value, name=OWNER):
    return {'category': {'@term': 'StandardODATA.' + name},
            'content': {'m:properties': {'d:Ref_Key': REF, 'd:Value': value}}}


def _rep(db, **options):
    return Replicator('http://fake/odata/standard.odata', None, db.engine,
                      exchange_name='Test', queue_guid=TEST_QUEUE_GUID, db_schema=db.schema,
                      **options)


def test_new_field_after_failed_refresh_is_retried_without_periodic_poll(db, monkeypatch):
    with _rep(db, metadata_refresh_cycles=0) as rep:
        calls = []

        def fetch():
            calls.append(1)
            if len(calls) == 2:
                raise ConnectionError
            obj = _schema('String')
            if len(calls) > 2:
                obj['New'] = 'Int64'
            return {OWNER: obj}

        monkeypatch.setattr(rep.metadata, '_fetch_and_parse_metadata', fetch)
        rep.metadata.get_metadata()
        entry = _entry('v')
        entry['content']['m:properties']['d:New'] = {'@m:type': 'Edm.Int64', '#text': '123'}
        with pytest.raises(ConnectionError):
            rep.changes.read_data_entries([entry])
        rep.changes.read_data_entries([entry])
        assert len(calls) == 3 and rep.changes[OWNER].data['New'] == [123]


@pytest.mark.parametrize('crash', [True, False])
def test_once_queues_before_ack_and_survives_restart(db, monkeypatch, crash):
    def fetch():
        return {OWNER: _schema('String'), 'Catalog_Other': _schema('String', 'Catalog_Other')}

    with _rep(db) as rep:
        def read():
            rep.changes.message_no = rep.changes.exchange_message_no = 17
            rep.changes.entries_read = 1
            rep.changes.read_data_entries([_entry('saved')])

        def confirm():
            assert rep.metadata.list_full_load_required() == [OWNER]
            sent.append(17)
            if crash:
                raise SystemExit

        sent = []
        monkeypatch.setattr(rep.metadata, '_fetch_and_parse_metadata', fetch)
        monkeypatch.setattr(rep.changes, 'read_changes', read)
        monkeypatch.setattr(rep.changes, 'notify_changes_received', confirm)
        if crash:
            with pytest.raises(SystemExit):
                rep.run_once()
        else:
            rep.run_once()
        assert sent == [17] and rep.metadata.list_full_load_required() == [OWNER]

    with _rep(db) as restarted:
        monkeypatch.setattr(restarted.metadata, '_fetch_and_parse_metadata', fetch)
        monkeypatch.setattr(restarted.changes, 'read_changes', lambda: None)
        restarted.changes.entries_read = 0
        restarted.run_once()
        assert restarted.metadata.list_full_load_required() == [OWNER]


@pytest.mark.parametrize('options, interval', [({}, 30), ({'metadata_refresh_cycles': 2}, 2),
                                                ({'metadata_refresh_cycles': 0}, 0)])
def test_refresh_counts_empty_polls(db, monkeypatch, options, interval):
    with _rep(db, **options) as rep:
        polls, refreshes = [], []

        def fetch():
            refreshes.append(len(polls))
            return {OWNER: _schema('String')}

        monkeypatch.setattr(rep.metadata, '_fetch_and_parse_metadata', fetch)
        monkeypatch.setattr(rep.changes, 'read_changes', lambda: polls.append(True))
        rep.changes.entries_read = 0
        with monkeypatch.context() as patch:
            patch.setattr(rep, '_claim_node', lambda: False)
            rep.run_once()
        for _ in range(33):
            rep.run_once()
        assert len(polls) == 33
        assert refreshes == (list(range(0, 33, interval)) if interval else [0])


@pytest.mark.parametrize('enabled', [True, False])
def test_refresh_orders_history_for_owner_without_cdc_rows(db, monkeypatch, enabled):
    with _rep(db, metadata_refresh_cycles=1, automatic_full_load=enabled) as rep:
        snapshots = iter([{OWNER: _schema('String'), PART: _schema('String', PART)},
                          {OWNER: _schema('String'), PART: _schema('Double', PART)}])
        monkeypatch.setattr(rep.metadata, '_fetch_and_parse_metadata', lambda: next(snapshots))
        monkeypatch.setattr(rep.changes, 'read_changes', lambda: None)
        rep.changes.entries_read = 0
        rep.run_once()
        assert rep.metadata.list_full_load_required() == []
        rep.run_once()
        assert rep.metadata.list_full_load_required() == ([OWNER] if enabled else [])
        if enabled:
            table = rep.metadata.objects_table
            with db.engine.connect() as conn:
                reason = conn.execute(select(table.c.full_load_request_reason).where(
                    table.c.object_full_name == OWNER)).scalar_one()
            assert f'{PART}: Value (String -> Double)' in reason


@pytest.mark.parametrize('scheduled', [True, False])
def test_type_order_failure_skips_cycle_without_ack(db, monkeypatch, caplog, scheduled):
    with _rep(db, metadata_refresh_cycles=1) as rep:
        events = []

        def read():
            events.append('poll')
            rep.changes.message_no = rep.changes.entries_read = 1
            rep.changes.read_data_entries([_entry('12.5')])

        def fail(*args, **kwargs):
            raise RuntimeError('registry unavailable')

        monkeypatch.setattr(rep.metadata, '_fetch_and_parse_metadata', lambda: {OWNER: _schema('Int64')})
        rep.metadata.get_metadata()
        rep._cycles_since_metadata_refresh = int(scheduled)
        monkeypatch.setattr(rep.metadata, '_fetch_and_parse_metadata', lambda: {OWNER: _schema('Double')})
        monkeypatch.setattr(rep.changes, 'read_changes', read)
        monkeypatch.setattr(rep, '_save_changes', lambda: events.append('save'))
        monkeypatch.setattr(rep, '_confirm_package', lambda: events.append('confirm'))
        with monkeypatch.context() as mp:
            mp.setattr(rep.metadata, 'require_full_load', fail)
            rep.run_once()
        assert events == ([] if scheduled else ['poll'])
        assert any(r.levelname == 'ERROR' and 'registry unavailable' in r.message for r in caplog.records)
        rep.run_once()
        assert events[-3:] == ['poll', 'save', 'confirm']
        assert rep.metadata.list_full_load_required() == [OWNER]


def test_conversion_error_triggers_refresh_before_skipping(db, monkeypatch):
    with _rep(db, metadata_refresh_cycles=2) as rep:
        events = []

        def fetch():
            events.append('refresh')
            return {OWNER: _schema('Int64' if len(events) == 1 else 'Double')}

        def read():
            events.append('poll')
            rep.changes.message_no = rep.changes.entries_read = 1
            rep.changes.read_data_entries([_entry('12.5')])

        monkeypatch.setattr(rep.metadata, '_fetch_and_parse_metadata', fetch)
        monkeypatch.setattr(rep.changes, 'read_changes', read)
        monkeypatch.setattr(rep, '_save_changes', lambda: events.append('save'))
        monkeypatch.setattr(rep, '_confirm_package', lambda: events.append('confirm'))
        rep.run_once()
        assert events == ['refresh', 'poll', 'refresh', 'save', 'confirm']
        assert rep.changes[OWNER].data['Value'] == [Decimal('12.5')]


@pytest.mark.parametrize('value', ['bad integer', {'@m:type': 'Edm.Double', '#text': '12.5'}])
def test_unresolved_cdc_type_error_has_bounded_retries(db, monkeypatch, caplog, value):
    good = 'Catalog_Good'
    with _rep(db, metadata_refresh_cycles=0) as rep:
        monkeypatch.setattr(rep.metadata, '_fetch_and_parse_metadata',
                            lambda: {OWNER: _schema('Int64'), good: _schema('String', good)})

        def read():
            rep.changes.message_no, rep.changes.entries_read = 1, 2
            rep.changes.exchange_message_no = 1
            rep.changes.read_data_entries([_entry(value), _entry('saved', good)])

        sent = []
        monkeypatch.setattr(rep.changes, 'read_changes', read)
        monkeypatch.setattr(rep.changes, 'notify_changes_received', lambda: sent.append(1))
        for _ in range(PARSE_FAILURE_LIMIT - 1):
            rep.run_once()
            assert not sent
        rep.run_once()
        assert sent == [1] and OWNER not in rep.changes and good in rep.changes
        assert 'CHANGES LOST' in caplog.text and OWNER in caplog.text


@pytest.mark.parametrize('scheduled', [True, False])
def test_sql_failure_never_consumes_parse_attempts(db, monkeypatch, scheduled):
    from sqlalchemy.exc import OperationalError

    with _rep(db, metadata_refresh_cycles=1) as rep:
        monkeypatch.setattr(rep.metadata, '_fetch_and_parse_metadata', lambda: {OWNER: _schema('String')})
        rep.metadata.get_metadata()
        rep._cycles_since_metadata_refresh = int(scheduled)

        def fail(*args, **kwargs):
            raise OperationalError('sync', None, Exception('offline'))

        def read():
            rep.changes.read_data_entries([], required_metadata=['Catalog_Unknown'])

        monkeypatch.setattr(rep.metadata, '_sync_objects', fail)
        monkeypatch.setattr(rep.changes, 'read_changes', read)
        monkeypatch.setattr(rep.changes, 'notify_changes_received', lambda: pytest.fail('unexpected ACK'))
        with pytest.raises(OperationalError):
            rep.run_once()
        assert not rep._parse_failures


def test_failed_scheduled_refresh_does_not_block_poll(db, monkeypatch, caplog):
    with _rep(db, metadata_refresh_cycles=1) as rep:
        events = []

        def fetch():
            events.append('refresh')
            if events.count('refresh') == 2:
                raise ConnectionError('metadata unavailable')
            return {OWNER: _schema('String')}

        rep.changes.entries_read = 0
        monkeypatch.setattr(rep.metadata, '_fetch_and_parse_metadata', fetch)
        monkeypatch.setattr(rep.changes, 'read_changes', lambda: events.append('poll'))
        rep.run_once()
        rep.run_once()
        assert events == ['refresh', 'poll', 'refresh', 'poll']
        assert 'continuing CDC with the last snapshot' in caplog.text
        rep.run_once()
        assert events == ['refresh', 'poll', 'refresh', 'poll', 'refresh', 'poll']


@pytest.mark.parametrize('value, expected', [('00123', '00123'),
    ({'@m:type': 'Edm.Double', '@m:null': 'true'}, None)])
def test_ambiguous_text_and_null_do_not_prompt_refresh(monkeypatch, value, expected):
    metadata = MetadataReader('http://fake')
    metadata[OWNER] = _schema('String')
    monkeypatch.setattr(metadata, 'get_metadata', lambda **kw: pytest.fail('unexpected refresh'))
    reader = DataReader('http://fake', metadata)
    reader.read_data_entries([_entry(value)])
    assert reader[OWNER].data['Value'] == [expected]


@pytest.mark.parametrize('new_type', ['Double', 'Int64'])
def test_explicit_conflict_reparses_entire_response(monkeypatch, new_type):
    metadata = MetadataReader('http://fake')
    metadata[OWNER] = _schema('Int64')
    calls = []

    def fetch():
        calls.append(True)
        return {OWNER: _schema(new_type)}

    monkeypatch.setattr(metadata, '_fetch_and_parse_metadata', fetch)
    reader = DataReader('http://fake', metadata)
    entries = [_entry('123'), _entry({'@m:type': 'Edm.Double', '#text': '12.5'})]
    if new_type == 'Double':
        reader.read_data_entries(entries)
        values = reader[OWNER].data['Value']
        assert values == [Decimal('123'), Decimal('12.5')]
        assert all(isinstance(value, Decimal) for value in values)
    else:
        with pytest.raises(SourceTypeError, match='conflicts with'):
            reader.read_data_entries(entries)
        assert not reader
    assert calls == [True]


def test_concurrent_conflicting_responses_share_refresh(monkeypatch):
    metadata = MetadataReader('http://fake')
    metadata[OWNER] = _schema('Int64')
    barrier = Barrier(2, timeout=5)
    calls = []
    refresh = metadata.get_metadata

    def coordinated_refresh(**kwargs):
        barrier.wait()
        refresh(**kwargs)

    def fetch():
        calls.append(True)
        return {OWNER: _schema('Double')}

    def read():
        reader = DataReader('http://fake', metadata)
        reader.read_data_entries([_entry({'@m:type': 'Edm.Double', '#text': '12.5'})])
        return reader[OWNER].data['Value']

    monkeypatch.setattr(metadata, '_fetch_and_parse_metadata', fetch)
    monkeypatch.setattr(metadata, 'get_metadata', coordinated_refresh)
    with ThreadPoolExecutor(2) as executor:
        assert list(executor.map(lambda _: read(), range(2))) == [[Decimal('12.5')]] * 2
    assert calls == [True]