"""Atom Tombstones: форма ответа 1С из пакета 511, с тестовыми GUID."""
from uuid import UUID
from urllib.parse import quote

import pytest
from requests import Response
from sqlalchemy import MetaData, Table, select, text

from onecdc import Replicator
from onecdc.common_functions import ODataFormatError
from onecdc.metadata_reader import MetadataObject

OWNER = 'Document_ConsoForReport'
PART = OWNER + '_Data'
REF = UUID(int=1)


def deleted(key=REF, name=OWNER):
    return (f'''<at:deleted-entry ref="http://fake/{name}(guid'{key}')" '''
            'when="2026-12-25T12:26:38"/>')


def live(key):
    return f'''<entry><category term="StandardODATA.{OWNER}"/>
        <content><m:properties><d:Ref_Key>{key}</d:Ref_Key><d:Number>123</d:Number>
        <d:DeletionMark>false</d:DeletionMark>
        <d:Data m:type="Collection(StandardODATA.{PART})">
        <d:element><d:LineNumber>1</d:LineNumber></d:element>
        <d:element><d:LineNumber>2</d:LineNumber></d:element></d:Data>
        </m:properties></content></entry>'''


@pytest.fixture
def cycle(db, monkeypatch):
    repl = Replicator(odata_url='http://fake', odata_auth=None, exchange_name='Test',
                      queue_guid=str(UUID(int=100)), engine=db.engine, db_schema=db.schema,
                      automatic_full_load=False)
    meta = repl.metadata
    meta[OWNER] = MetadataObject(OWNER, {'Ref_Key': 'Guid', 'Number': 'String',
                                        'DeletionMark': 'Boolean'}, {'Ref_Key': 'Guid'})
    pk = {'Ref_Key': 'Guid', 'LineNumber': 'Int64'}
    meta[PART] = MetadataObject(PART, pk.copy(), pk, object_key=['Ref_Key'], is_table_part=True)
    meta.is_loaded = True
    sent = []
    monkeypatch.setattr(repl.changes, 'get_last_received_no', lambda: 510)
    monkeypatch.setattr(repl.changes, 'notify_changes_received', lambda: sent.append(511))

    def run(xml, notify=True, *, raw=False):
        response = Response()
        response.status_code = 200
        response._content = (xml if raw else
            f'<feed xmlns="http://www.w3.org/2005/Atom" xmlns:d="d" xmlns:m="m" '
            f'xmlns:at="http://purl.org/atompub/tombstones/1.0">{xml}</feed>').encode()
        response._content_consumed = True
        monkeypatch.setattr('onecdc.change_reader.requests.post', lambda *a, **kw: response)
        repl.run_once(notify_changes=notify)

    def rows(name):
        table = Table(name, MetaData(), schema=db.schema, autoload_with=db.engine)
        with db.engine.connect() as conn:
            return conn.execute(select(table)).mappings().all()

    try:
        yield run, rows, sent, repl
    finally:
        repl.close()


def test_debug_polls_and_new_message_do_not_inherit_attempts(cycle, monkeypatch):
    run, _, sent, repl = cycle
    for _ in range(3):
        run(deleted('bad'), notify=False)
    with repl.engine.connect() as conn:
        row = conn.execute(select(repl._progress.table)).one()
        assert row.state is None and row.pending_since is None and row.parse_failures is None
    run(deleted('bad'))
    run(deleted('bad'))
    assert repl._parse_failures == {'<deleted-entry>': 2}
    monkeypatch.setattr(repl.changes, 'get_last_received_no', lambda: 511)
    run(deleted('bad'))
    assert not sent and repl._parse_failures == {'<deleted-entry>': 1}


def test_new_failure_blocks_ack_even_after_three_cycles(cycle, caplog):
    run, _, sent, repl = cycle
    run(deleted('bad'))
    run(deleted('bad'))
    run(deleted('bad') + '<entry/>')
    assert not sent and 'CHANGES LOST' not in caplog.text
    assert repl._parse_failures == {'<deleted-entry>': 3, '<entry>': 1}
    assert 'CDC STALLED' in caplog.text
    run('<entry/>')
    assert not sent and repl._parse_failures == {'<entry>': 2}
    run('<entry/>')
    assert sent == [511]


def test_unknown_ack_is_reconciled_without_early_loss(cycle, monkeypatch, caplog):
    run, _, sent, repl = cycle
    table = repl._progress.table

    def status():
        with repl.engine.connect() as conn:
            return conn.execute(select(table)).mappings().one()

    def timeout():
        raise TimeoutError('no reply')

    monkeypatch.setattr(repl.changes, 'notify_changes_received', timeout)
    run(deleted('bad'))
    run(deleted('bad'))
    with pytest.raises(TimeoutError):
        run(deleted('bad'))
    assert not sent and 'CHANGES LOST' not in caplog.text
    assert status().state == 'CONFIRMATION_UNKNOWN'
    log = repl.onecdc_replicator_log.table
    losses = select(log).where(log.c.type == 'cdc_loss')
    with repl.engine.connect() as conn:
        assert not conn.execute(losses).all()
    monkeypatch.setattr(repl.changes, 'get_last_received_no', lambda: 511)
    run('')
    run('')
    assert status().last_loss_message_no == status().last_confirmed_message_no == 511
    assert status().last_loss_objects == ['<deleted-entry>']
    assert not status().pending_since and status().consecutive_failures == 0
    assert caplog.text.count('CHANGES LOST') == 1
    with repl.engine.connect() as conn:
        loss = conn.execute(losses).one()
    assert (loss.queue_guid, loss.message_no, loss.object) == (repl._queue_guid, 511, '<deleted-entry>')
    assert loss.finished_at and loss.status == 'lost'
    with repl.engine.begin() as conn:
        conn.execute(log.update().where(log.c.id == loss.id).values(
            started_at=text("now() - interval '60 days'")))
    assert repl.onecdc_replicator_log.cleanup() == 1
    assert status().last_loss_objects == ['<deleted-entry>']


def test_loss_journal_failure_does_not_undo_confirmation(cycle, monkeypatch):
    run, _, sent, repl = cycle

    def broken(*args):
        raise RuntimeError('journal unavailable')

    monkeypatch.setattr(repl.onecdc_replicator_log, 'record_loss', broken)
    for _ in range(3):
        run(deleted('bad'))
    with repl.engine.connect() as conn:
        row = conn.execute(select(repl._progress.table)).one()
    assert sent and row.state == 'CONFIRMED' and row.last_loss_objects == ['<deleted-entry>']


def test_bad_part_preserves_old_rows_and_accepts_siblings(cycle):
    run, rows, sent, repl = cycle
    run(live(REF), notify=False)
    pk = {'Ref_Key': 'Guid', 'LineNumber': 'Int64'}
    for suffix in ('Before', 'After'):
        name = OWNER + '_' + suffix
        repl.metadata[name] = MetadataObject(name, pk.copy(), pk, object_key=['Ref_Key'], is_table_part=True)
    xml = live(REF)
    part = xml[xml.index('<d:Data '):xml.index('</d:Data>') + len('</d:Data>')]
    run(xml.replace(part, part.replace('Data', 'Before') + '<d:Data>broken</d:Data>' + part.replace('Data', 'After')))
    assert not sent and set(repl.changes.failed_objects) == {PART}
    assert len(rows(OWNER + '_Before')) == len(rows(OWNER + '_After')) == 2
    assert len(rows(PART)) == 2 and not any(r.is_deleted_or_empty for r in rows(PART))


def test_internal_parser_error_is_not_a_bad_entry(cycle, monkeypatch):
    run, _, sent, repl = cycle

    def bug(*args):
        raise ValueError('unexpected internal error')

    monkeypatch.setattr(repl.changes, '_get_entity_records', bug)
    with pytest.raises(ValueError, match='internal error'):
        run(live(REF))
    assert not sent and not repl._parse_failures


def test_identical_replay_touches_parts_under_owner_lease(cycle):
    run, rows, sent, repl = cycle
    repl.metadata._sync_objects(list(repl.metadata))
    xml = live(UUID(int=1))
    run(xml, notify=False)
    with repl.claim_full_load(OWNER) as claimed:
        assert claimed
        started = repl.writer.db_now()
        run(xml)
        assert len(rows(PART)) == 2
        assert all(r.merged_on >= started for r in rows(PART))
    assert sent == [511]


def test_snapshot_starts_between_owner_and_part_writes(cycle, monkeypatch):
    from contextlib import ExitStack

    run, rows, sent, repl = cycle
    repl.metadata._sync_objects(list(repl.metadata))
    xml = live(UUID(int=1))
    run(xml, notify=False)
    save = repl.writer.save
    with ExitStack() as stack:
        def acquire_after_owner(name, data, **kwargs):
            result = save(name, data, **kwargs)
            if name == OWNER:
                assert stack.enter_context(repl.claim_full_load(OWNER))
                started.append(repl.writer.db_now())
            return result

        started = []
        monkeypatch.setattr(repl.writer, 'save', acquire_after_owner)
        run(xml)
        assert len(started) == 1 and len(rows(PART)) == 2
        assert all(r.merged_on >= started[0] for r in rows(PART))
    assert sent == [511]


def test_first_tombstone_declares_complete_schema(cycle):
    run, rows, sent, repl = cycle
    repl.metadata._sync_objects(list(repl.metadata))
    key = UUID(int=1)
    run(deleted(key))
    assert rows(OWNER)[0].Number is None
    run(live(key))
    run(deleted(key))
    assert rows(OWNER)[0].Number == '123'
    assert rows(OWNER)[0].is_deleted_or_empty


def test_only_deletions_replay_and_empty_feed(cycle):
    run, rows, sent, repl = cycle
    repl.metadata._sync_objects(list(repl.metadata))
    xml = ''.join(deleted(UUID(int=n)) for n in range(1, 6))
    run(xml, notify=False)
    assert not sent
    assert repl.changes.entries_read == 5
    run(xml)
    assert len(rows(OWNER)) == 5
    assert all(r.is_deleted_or_empty and r.exchange_message_no == 511 for r in rows(OWNER))
    run('')
    assert not repl.changes.deletions and repl.changes.entries_read == 0
    assert sent == [511]
    t = repl.metadata.objects_table
    with repl.engine.connect() as conn:
        assert conn.scalars(select(t.c.object_full_name).where(t.c.received_via_cdc)).all() == [OWNER]


def test_failed_order_prevents_ack_until_replay(cycle, monkeypatch, caplog):
    run, rows, sent, repl = cycle
    repl._automatic_full_load = True
    repl.metadata._sync_objects(list(repl.metadata))

    def unavailable(*args, **kwargs):
        raise RuntimeError('registry unavailable')

    with monkeypatch.context() as mp:
        mp.setattr(repl.metadata, 'request_new_objects', unavailable)
        run(live(REF))
    assert not sent and rows(OWNER)[0].Ref_Key == REF
    assert any(r.levelname == 'ERROR' and '511' in r.message and 'registry unavailable' in r.message
               for r in caplog.records)
    run(live(REF))
    assert sent == [511] and len(rows(OWNER)) == 1
    assert repl.metadata.list_full_load_required() == [OWNER]


def test_tombstone_uses_response_snapshot_for_parts(cycle, monkeypatch):
    run, rows, sent, repl = cycle
    original = repl.changes._read_deletions

    def replace_snapshot(refs):
        repl.metadata.data = {OWNER: repl.metadata[OWNER]}
        original(refs)

    monkeypatch.setattr(repl.changes, '_read_deletions', replace_snapshot)
    run(deleted())
    assert sent == [511] and rows(PART)[0].Ref_Key == REF


def test_tombstone_refresh_outage_never_spends_retry_budget(cycle, monkeypatch, caplog):
    from onecdc.replicator import PARSE_FAILURE_LIMIT

    run, _, sent, repl = cycle

    def unavailable(**kwargs):
        raise ConnectionError

    monkeypatch.setattr(repl.metadata, 'get_metadata', unavailable)
    for _ in range(PARSE_FAILURE_LIMIT + 1):
        with pytest.raises(ConnectionError):
            run(deleted(name='Catalog_Unknown'))
    assert not sent and not repl._parse_failures and 'CHANGES LOST' not in caplog.text
    assert 'CDC STALLED' in caplog.text


def test_tombstone_refresh_outage_retries_until_recovery(cycle, monkeypatch):
    run, rows, sent, repl = cycle
    owner = repl.metadata.pop(OWNER)

    def unavailable(**kwargs):
        raise ConnectionError

    monkeypatch.setattr(repl.metadata, 'get_metadata', unavailable)
    with pytest.raises(ConnectionError):
        run(deleted())
    assert not sent
    repl.metadata[OWNER] = owner
    run(deleted())
    assert sent == [511] and rows(OWNER)[0].is_deleted_or_empty
    assert OWNER not in repl._parse_failures


@pytest.mark.parametrize('ref', ['', str(UUID(int=0))])
def test_missing_or_empty_owner_ref_is_not_written(cycle, ref):
    run, rows, sent, repl = cycle
    invalid = live(ref) if ref else live(REF).replace(f'<d:Ref_Key>{REF}</d:Ref_Key>', '')
    run(invalid + live(REF))
    assert not sent and OWNER in repl.changes.failed_objects
    assert [r.Ref_Key for r in rows(OWNER)] == [REF]


def test_mixed_deleted_owner_preserves_attributes_and_marks_only_its_parts(cycle):
    run, rows, sent, repl = cycle
    run(live(REF), notify=False)
    before = rows(OWNER)[0].merged_on
    run(deleted() + live(UUID(int=2)))
    assert sent == [511] and repl.changes.entries_read == 2
    owners = {r.Ref_Key: r for r in rows(OWNER)}
    assert owners[REF].is_deleted_or_empty and owners[REF].Number == '123'
    assert owners[REF].merged_on > before
    assert not owners[UUID(int=2)].is_deleted_or_empty
    parts = rows(PART)
    assert len(parts) == 4
    assert all(r.is_deleted_or_empty == (r.Ref_Key == REF) for r in parts)


def test_catalog_with_encoded_name_and_alternate_prefix(cycle):
    run, _, sent, repl = cycle
    name = 'Catalog_Товары'
    repl.metadata[name] = MetadataObject(name, {'Ref_Key': 'Guid'}, {'Ref_Key': 'Guid'})
    xml = deleted(name=quote(name)).replace('at:deleted-entry',
        't:deleted-entry xmlns:t="http://purl.org/atompub/tombstones/1.0"')
    run(xml)
    assert repl.changes.deletions[name].data['Ref_Key'] == [REF]
    assert repl.changes.rows_read() == 1 and sent == [511]


@pytest.mark.parametrize('invalid', [deleted('invalid'), deleted('-' * 36),
    '<at:deleted-entry/>', '<x:deleted-entry xmlns:x="urn:unexpected"/>',
    '<at:deleted-entry ref="http://[broken"/>'])
@pytest.mark.parametrize('mixed', [True, False])
def test_bad_tombstone_has_bounded_retries(cycle, caplog, invalid, mixed):
    run, rows, sent, repl = cycle
    run((live(REF) + deleted(UUID(int=2)) if mixed else '') + invalid)
    assert not sent
    for _ in range(2):
        run((live(REF) + deleted(UUID(int=2)) if mixed else '') + invalid)
    assert sent == [511] and 'CHANGES LOST' in caplog.text
    assert repl.changes.entries_read == (3 if mixed else 1)
    if mixed:
        assert {r.Ref_Key: r.is_deleted_or_empty for r in rows(OWNER)} == {REF: False, UUID(int=2): True}
    assert 'skipping malformed deleted-entry' in caplog.text


def test_malformed_entries_do_not_block_valid_rows(cycle, caplog):
    run, rows, sent, repl = cycle
    run('<entry/><entry>bad</entry><entry><category/><category/></entry>' + live(REF))
    assert not sent and repl.changes.entries_read == 4
    assert rows(OWNER)[0].Ref_Key == REF
    assert 'skipped 3 malformed Atom entry' in caplog.text


@pytest.mark.parametrize('body', ['<feed>broken', '<feed>not a feed</feed>', '<html/>'])
def test_unreadable_response_is_not_confirmed(cycle, body):
    run, _, sent, _ = cycle
    with pytest.raises(ODataFormatError):
        run(body, raw=True)
    assert not sent


@pytest.mark.parametrize('method', ['start', 'write_result'])
def test_journal_failure_does_not_block_writes_or_ack(cycle, monkeypatch, caplog, method):
    run, rows, sent, repl = cycle

    def fail(*args, **kwargs):
        raise RuntimeError('journal unavailable')

    monkeypatch.setattr(repl.onecdc_replicator_log, method, fail)
    run(live(REF))
    assert sent == [511] and rows(OWNER)[0].Ref_Key == REF and len(rows(PART)) == 2
    assert 'CDC journal' in caplog.text


def test_missing_registry_entry_blocks_ack(cycle, monkeypatch, caplog):
    run, _, sent, repl = cycle
    repl._automatic_full_load = True
    repl.metadata._sync_objects([PART])
    monkeypatch.setattr(repl.metadata, 'get_metadata', lambda: None)
    run(deleted())
    assert not sent and 'Missing registry entries' in caplog.text


@pytest.mark.parametrize('bad_metadata', ['missing', 'table_part', 'wrong_key'])
def test_only_skipped_deletion_retries(cycle, monkeypatch, caplog, bad_metadata):
    run, _, sent, repl = cycle
    name = 'Catalog_Products'
    refreshed = []
    monkeypatch.setattr(repl.metadata, 'get_metadata', lambda **kw: refreshed.append(kw))
    if bad_metadata == 'table_part':
        name = PART
    elif bad_metadata == 'wrong_key':
        repl.metadata[name] = MetadataObject(name, {'Ref_Key': 'Guid'}, {})

    run(deleted(name=name))

    assert not sent and repl.changes.entries_read == 1
    assert name in repl.changes.failed_objects and not repl.changes.deletions
    assert len(refreshed) == (1 if bad_metadata == 'missing' else 0)
    assert any(r.levelname == 'ERROR' and f'skipping 1 deleted-entry for {name}' in r.message
               for r in caplog.records)


def test_conflict_keeps_live_entry_but_applies_other_deletions(cycle, caplog):
    run, rows, sent, _ = cycle
    other = UUID(int=2)
    run(live(other), notify=False)

    run(live(REF) + deleted() + deleted(other))

    assert sent == [511]
    assert {r.Ref_Key: r.is_deleted_or_empty for r in rows(OWNER)} == {REF: False, other: True}
    parts = rows(PART)
    assert len(parts) == 4
    assert all(r.is_deleted_or_empty == (r.Ref_Key == other) for r in parts)
    assert any(r.levelname == 'ERROR' and 'conflicting live entry' in r.message
               and str(REF) in r.message for r in caplog.records)


@pytest.mark.parametrize('bad_key', ['primary_key', 'object_key'])
def test_invalid_table_part_key_skips_only_that_part(cycle, monkeypatch, caplog, bad_key):
    run, rows, sent, repl = cycle
    run(live(REF), notify=False)
    monkeypatch.setattr(repl.metadata[PART], bad_key, None)
    good_part = OWNER + '_Other'
    pk = {'Ref_Key': 'Guid', 'LineNumber': 'Int64'}
    repl.metadata[good_part] = MetadataObject(good_part, pk.copy(), pk,
                                              object_key=['Ref_Key'], is_table_part=True)

    run(deleted())

    assert not sent and PART in repl.changes.failed_objects
    assert rows(OWNER)[0].is_deleted_or_empty
    assert len(rows(PART)) == 2 and not any(r.is_deleted_or_empty for r in rows(PART))
    assert rows(good_part)[0].is_deleted_or_empty
    assert any(r.levelname == 'ERROR' and PART in r.message and 'invalid table part key' in r.message
               for r in caplog.records)


def test_failed_part_write_never_confirms(cycle, monkeypatch):
    run, _, sent, repl = cycle
    save = repl.writer.save

    def fail_part(name, *args, **kwargs):
        if name == PART:
            raise RuntimeError('part failure')
        return save(name, *args, **kwargs)

    monkeypatch.setattr(repl.writer, 'save', fail_part)
    with pytest.raises(RuntimeError, match='part failure'):
        run(deleted())
    assert not sent