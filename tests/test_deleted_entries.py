"""Atom Tombstones: форма ответа 1С из пакета 511, с тестовыми GUID."""
from uuid import UUID
from urllib.parse import quote

import pytest
from requests import Response
from sqlalchemy import MetaData, Table, select

from onecdc import Replicator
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

    def run(xml, notify=True):
        response = Response()
        response.status_code = 200
        response._content = (f'<feed xmlns="http://www.w3.org/2005/Atom" xmlns:d="d" xmlns:m="m" '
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


def test_only_deletions_replay_and_empty_feed(cycle):
    run, rows, sent, repl = cycle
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


def test_bad_ref_never_confirms_mixed_package(cycle):
    run, _, sent, _ = cycle
    with pytest.raises(ValueError, match='deleted-entry'):
        run(live(REF) + deleted('invalid'))
    assert not sent


def test_conflicting_entry_and_deletion_are_not_saved_or_confirmed(cycle):
    run, rows, sent, _ = cycle
    run(live(REF), notify=False)
    before = rows(OWNER)
    before_parts = rows(PART)

    with pytest.raises(ValueError, match='Conflicting entry and deleted-entry'):
        run(live(REF) + deleted())

    assert rows(OWNER) == before
    assert sorted(rows(PART), key=lambda row: row.LineNumber) == sorted(
        before_parts, key=lambda row: row.LineNumber)
    assert not sent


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