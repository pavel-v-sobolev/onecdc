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


def test_conversion_error_advances_count_but_does_not_save_or_confirm(db, monkeypatch):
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
        for _ in range(2):
            with pytest.raises(SourceTypeError, match='cannot convert value to Int64'):
                rep.run_once()
        assert events == ['refresh', 'poll', 'poll']
        rep.run_once()
        assert events == ['refresh', 'poll', 'poll', 'refresh', 'poll', 'save', 'confirm']
        assert rep.changes[OWNER].data['Value'] == [Decimal('12.5')]


def test_failed_scheduled_refresh_retries_before_next_poll(db, monkeypatch):
    with _rep(db, metadata_refresh_cycles=1) as rep:
        events = []

        def fetch():
            events.append('refresh')
            if events.count('refresh') == 2:
                raise RuntimeError('metadata unavailable')
            return {OWNER: _schema('String')}

        rep.changes.entries_read = 0
        monkeypatch.setattr(rep.metadata, '_fetch_and_parse_metadata', fetch)
        monkeypatch.setattr(rep.changes, 'read_changes', lambda: events.append('poll'))
        rep.run_once()
        with pytest.raises(RuntimeError, match='metadata unavailable'):
            rep.run_once()
        assert events == ['refresh', 'poll', 'refresh']
        rep.run_once()
        assert events == ['refresh', 'poll', 'refresh', 'refresh', 'poll']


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