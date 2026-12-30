"""Прямой переход с выпущенных схем PostgreSQL без промежуточных версий и живой 1С."""

from pathlib import Path

import pytest
from sqlalchemy import select, text
from sqlalchemy.schema import CreateSchema, DropSchema

from conftest import TEST_QUEUE_GUID
from onecdc import Replicator


SNAPSHOTS = Path(__file__).with_name('upgrade')
OBJECTS = ['Catalog_Queued', 'Catalog_Loaded', 'Catalog_Pending']


def _open(engine, schema):
    return Replicator('http://fake/odata/standard.odata', None, engine=engine, db_schema=schema,
                      exchange_name='Test', queue_guid=TEST_QUEUE_GUID)


def _structure(engine, schema):
    # Порядок колонок и имена автоматически созданных ограничений несущественны.
    with engine.connect() as conn:
        conn.exec_driver_sql(f'SET LOCAL search_path TO "{schema}"')
        columns = conn.execute(text('''
            SELECT c.relname, a.attname, format_type(a.atttypid, a.atttypmod),
                   a.attnotnull, pg_get_expr(d.adbin, d.adrelid)
              FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid
              LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum
             WHERE c.relnamespace = current_schema()::regnamespace AND c.relkind = 'r'
               AND a.attnum > 0 AND NOT a.attisdropped
        '''))
        constraints = conn.execute(text('''
            SELECT conrelid::regclass::text, pg_get_constraintdef(oid)
              FROM pg_constraint WHERE connamespace = current_schema()::regnamespace
        '''))
        indexes = conn.execute(text('''
            SELECT tablename, indexdef FROM pg_indexes WHERE schemaname = current_schema()
        '''))
        return {'columns': set(columns), 'constraints': set(constraints),
                'indexes': {(table, ddl.replace(f'{schema}.', '')) for table, ddl in indexes}}


@pytest.fixture
def fresh(db):
    schema = db.schema + '_fresh'
    with db.engine.begin() as conn:
        conn.execute(CreateSchema(schema))
    try:
        with _open(db.engine, schema) as rep:
            rep.metadata._sync_objects(OBJECTS)
        yield _structure(db.engine, schema)
    finally:
        with db.engine.begin() as conn:
            conn.execute(DropSchema(schema, cascade=True))


def _restore(db, version):
    ddl = (SNAPSHOTS / f'{version}.sql').read_text(encoding='utf-8')
    with db.engine.begin() as conn:
        conn.exec_driver_sql(f'SET LOCAL search_path TO "{db.schema}"')
        conn.exec_driver_sql(ddl)
        conn.exec_driver_sql('''
            INSERT INTO onecdc_metadata_objects
                (object_full_name, full_load_is_required, last_full_load_dt) VALUES
                ('Catalog_Queued', true, NULL), ('Catalog_Loaded', false, now()),
                ('Catalog_Pending', false, NULL);
            INSERT INTO onecdc_replicator_log (object, started_at) VALUES ('old', now());
            INSERT INTO onecdc_replicator_log (object, started_at, type, finished_at) VALUES
                ('Catalog_Loaded', now(), 'changes', now()),
                ('Catalog_Pending', now(), 'full', now()),
                ('Catalog_Pending', now(), 'changes', NULL);
        ''')
        if version == '2.5.0':
            conn.exec_driver_sql("""UPDATE onecdc_metadata_objects SET received_via_cdc =
                (object_full_name = 'Catalog_Pending')""")
            conn.execute(text("""INSERT INTO onecdc_exchange_nodes
                (queue_guid, exchange_name, reader_owner, reader_heartbeat_at) VALUES
                (:guid, 'Test', 'old-reader', now()), ('other', 'Other', NULL, NULL)"""),
                {'guid': TEST_QUEUE_GUID})
        if version in ('2.4.0', '2.4.1', '2.5.0'):
            conn.exec_driver_sql("""UPDATE onecdc_replicator_log SET status =
                CASE WHEN finished_at IS NULL THEN 'failed' ELSE 'completed' END,
                finished_at = now() WHERE type IS NOT NULL""")
        if version == '2.4.0':
            conn.exec_driver_sql('UPDATE onecdc_metadata_objects SET pending_cdc_message = 17')
        return conn.scalar(text('SELECT last_full_load_dt::timestamptz FROM onecdc_metadata_objects '
                                "WHERE object_full_name = 'Catalog_Loaded'"))


@pytest.mark.parametrize('version', ['0.2.1', '1.2.0', '2.1.0', '2.2.0', '2.3.2', '2.4.0', '2.4.1', '2.5.0'])
def test_direct_upgrade(db, fresh, version):
    loaded_at = _restore(db, version)
    expected = {'Catalog_Queued'}
    if version == '2.4.0':
        expected.add('Catalog_Pending')

    for attempt in range(2):
        with _open(db.engine, db.schema) as rep:
            rep.metadata._sync_objects(OBJECTS)
            assert set(rep.metadata.list_full_load_required()) == expected
            assert rep.metadata.was_fully_loaded('Catalog_Loaded')
            t = rep.metadata.objects_table
            log = rep.onecdc_replicator_log
            if version == '2.5.0':
                assert rep._claim_node()
                if not attempt:
                    rep._progress.prepare(rep._node_handle, 18, {'bad': 'invalid'}, set(), 3)
                with db.engine.connect() as conn:
                    rows = conn.execute(select(rep._progress.table)).mappings()
                    nodes = {row.queue_guid: row for row in rows}
                assert nodes['other'].exchange_name == 'Other' and nodes['other'].state is None
                assert nodes[TEST_QUEUE_GUID].parse_failures == {'bad': 1}
                assert nodes[TEST_QUEUE_GUID].pending_message_no == 18
            if not attempt:
                log_id = log.start('Test', 'Catalog_Queued', 17, 'changes')
                log.write_result(log_id, finish=True)
            with db.engine.connect() as conn:
                rows = conn.execute(select(t.c.object_full_name, t.c.last_full_load_dt, t.c.received_via_cdc,
                                           t.c.full_load_requested_at, t.c.full_load_request_reason))
                state = {row.object_full_name: row for row in rows}
                assert dict(conn.execute(select(log.table.c.object, log.table.c.status).where(
                    log.table.c.object.in_(['old', 'Catalog_Queued']))).all()) == {
                    'old': None, 'Catalog_Queued': 'completed'}
        actual = _structure(db.engine, db.schema)
        for kind, required in fresh.items():
            # Устаревшие таблицы обработчиков могут остаться, но ничего не должно недоставать.
            assert not (missing := required - actual[kind]), (kind, missing)
        assert not any(c[1] == 'pending_cdc_message' for c in actual['columns'])
        assert not any(c[0] == 'onecdc_cdc_progress' or
                       (c[0] == 'onecdc_exchange_nodes' and c[1] in ('reader_owner', 'reader_heartbeat_at'))
                       for c in actual['columns'])
        assert set(state) == set(OBJECTS)
        assert {name for name, row in state.items() if row.received_via_cdc} == (
            set(OBJECTS) if version == '2.4.0' else
            {'Catalog_Pending'} if version == '2.5.0' else {'Catalog_Loaded'})
        assert state['Catalog_Loaded'].last_full_load_dt == loaded_at
        if version == '2.4.0':
            assert state['Catalog_Pending'].full_load_requested_at is not None
            assert '17' in state['Catalog_Pending'].full_load_request_reason
        if not attempt:
            first = actual, state
        else:
            assert (actual, state) == first


@pytest.mark.parametrize('missing', ['reader_owner', 'reader_heartbeat_at'])
def test_partial_node_upgrade(db, missing):
    _restore(db, '2.5.0')
    with db.engine.begin() as conn:
        conn.exec_driver_sql(f'ALTER TABLE "{db.schema}".onecdc_exchange_nodes DROP COLUMN {missing}')
    with _open(db.engine, db.schema) as rep:
        assert rep._claim_node()
    columns = {name for table, name, *_ in _structure(db.engine, db.schema)['columns']
               if table == 'onecdc_exchange_nodes'}
    assert not columns.intersection({'reader_owner', 'reader_heartbeat_at'})
    assert {'pending_message_no', 'parse_failures', 'pending_skips'} <= columns