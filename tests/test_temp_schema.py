"""
Оффлайн-тест схемы для временных таблиц (db_temp_schema).

Смысл параметра изменился, и тест — про новый. Промежуточную таблицу merge dbmerge на PostgreSQL
заводит настоящей TEMPORARY, в сессионной схеме, и переданную схему обнуляет сам: туда она больше
не попадает, и мы её туда больше не отправляем.

Осталось одно, зато настоящее: одноразовая таблица ключей полной выгрузки (см. full_load_keys).
TEMPORARY ей не годится — её пишут страницы из разных соединений пула, а читает конец прогона,
тогда как временная таблица видна только своей сессии. Поэтому она обычная (с WAL), и отдельная
схема для неё по-прежнему полезна: в ней нет ничего ценного, и таблицу, оставшуюся после падения
процесса, видно и не жалко удалить.
"""

import pytest
from sqlalchemy import Integer, MetaData, String, Table, inspect, select, text

from onecdc import DataObject, NameMapper
from onecdc.db_writer import DBWriter
from onecdc.full_load_keys import FullLoadKeys
from onecdc.metadata_reader import MetadataObject
from onecdc.replicator import Replicator
from conftest import TEST_QUEUE_GUID

REF = "R1"


@pytest.fixture
def temp_schema(db):
    """Отдельная схема под временные таблицы; сносим за собой сами."""
    name = f"{db.schema}_tmp"
    with db.engine.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{name}"'))
    try:
        yield name
    finally:
        with db.engine.begin() as conn:
            conn.execute(text(f'DROP SCHEMA IF EXISTS "{name}" CASCADE'))


def _save(writer):
    meta = MetadataObject("Catalog_X", {"Ref_Key": "String", "Val": "String"},
                          {"Ref_Key": "String"}, object_key=None)
    record = {"Ref_Key": REF, "Val": "a", "is_deleted_or_empty": False, "exchange_message_no": 1}
    return writer.save("Catalog_X", DataObject(meta, [record]))


def test_the_staging_table_of_a_merge_lands_nowhere(db, temp_schema):
    """
    dbmerge заводит её настоящей TEMPORARY: она живёт в сессионной схеме и исчезает с сессией.
    Раньше параметр доезжал до dbmerge и тот клал таблицу в указанную схему — теперь нет.
    """
    writer = DBWriter(db.engine, NameMapper(), schema=db.schema, temp_schema=temp_schema)

    _save(writer)

    inspector = inspect(db.engine)
    assert inspector.get_table_names(schema=temp_schema) == [], 'промежуточная таблица сюда не идёт'
    # А данные на месте, в своей схеме.
    table = Table("Catalog_X", MetaData(), schema=db.schema, autoload_with=db.engine)
    with db.engine.connect() as conn:
        assert conn.execute(select(table.c["Ref_Key"])).scalars().all() == [REF]


def test_the_keys_table_of_a_full_load_lives_in_the_temp_schema(db, temp_schema):
    """
    Ради этого параметр и остался. Таблица одноразовая: её видно на время прогона и не видно
    после — в том числе при ошибке, поэтому контекстный менеджер.
    """
    keys = FullLoadKeys(db.engine, target_table_name="Catalog_X",
                        key_columns={"Ref_Key": String()}, schema=temp_schema)

    with keys:
        tables = inspect(db.engine).get_table_names(schema=temp_schema)
        assert tables == [keys.name]
        assert keys.name.startswith('tmpkeys_'), 'имя должно быть разбираемым глазами'

    assert inspect(db.engine).get_table_names(schema=temp_schema) == [], 'таблица не прибрана'


def test_a_full_load_puts_its_keys_where_asked(db, temp_schema):
    rep = Replicator(odata_url="http://x", odata_auth=None, engine=db.engine,
                     exchange_name="E", queue_guid=TEST_QUEUE_GUID,
                     db_schema=db.schema, db_temp_schema=temp_schema)
    rep.metadata.is_loaded = True
    rep.metadata["Catalog_X"] = MetadataObject("Catalog_X", {"Ref_Key": "Guid"},
                                               {"Ref_Key": "Guid"})

    assert rep._full_load_keys("Catalog_X").schema == temp_schema
    rep.close()


def test_without_it_the_keys_table_goes_to_the_data_schema(db):
    """Не задана — кладём рядом с данными: параметр не обязателен, это гигиена, а не механика."""
    rep = Replicator(odata_url="http://x", odata_auth=None, engine=db.engine,
                     exchange_name="E", queue_guid=TEST_QUEUE_GUID, db_schema=db.schema)
    rep.metadata.is_loaded = True
    rep.metadata["Catalog_X"] = MetadataObject("Catalog_X", {"Ref_Key": "Guid"},
                                               {"Ref_Key": "Guid"})

    assert rep._full_load_keys("Catalog_X").schema == db.schema
    rep.close()


# --- уборка брошенных таблиц ключей ---------------------------------------------------------

def test_a_keys_table_left_by_a_killed_process_is_cleaned_up(db, temp_schema):
    """
    Таблица ключей снимается по выходу из блока, в том числе при ошибке. Но убитый процесс (OOM,
    docker kill) оставляет её навсегда, и за год таких остатков набирается столько, что список
    таблиц схемы перестаёт читаться — а это та же схема, где лежат данные, если отдельная не
    задана (хвост CDC-43).
    """
    from onecdc.full_load_keys import KEYS_TABLE_PREFIX, drop_orphaned_keys_tables

    old = f'{KEYS_TABLE_PREFIX}240101120000_Catalog_X_abcdef12'      # позавчерашняя
    fresh = None
    with db.engine.begin() as conn:
        conn.execute(text(f'CREATE TABLE "{temp_schema}"."{old}" (id int)'))
    keys = FullLoadKeys(db.engine, target_table_name="Catalog_X",
                        key_columns={"Ref_Key": String()}, schema=temp_schema)
    with keys:
        fresh = keys.name

        with db.engine.begin() as other:
            other.execute(text("SELECT pg_advisory_xact_lock(hashtext('onecdc.tmpkeys'), hashtext(:schema))"),
                          {'schema': temp_schema})
            assert drop_orphaned_keys_tables(db.engine, temp_schema) == []
        dropped = drop_orphaned_keys_tables(db.engine, temp_schema)

        assert dropped == [old]
        left = inspect(db.engine).get_table_names(schema=temp_schema)
        assert left == [fresh], 'идущий прогон трогать нельзя'


@pytest.mark.parametrize('restart', [True, False])
def test_keys_checked_before_marking(db, temp_schema, restart):
    with db.engine.begin() as conn:
        conn.execute(text(f'CREATE TABLE "{temp_schema}".facts '
                          '(id int, merged_on timestamptz, deleted bool default false)'))
        conn.execute(text(f'INSERT INTO "{temp_schema}".facts (id) VALUES (1)'))
        target = Table('facts', MetaData(), schema=temp_schema, autoload_with=conn)
        started = conn.scalar(text('SELECT now()'))
    with FullLoadKeys(db.engine, 'facts', {'id': Integer()}, temp_schema) as keys:
        with db.engine.connect() as conn:
            assert conn.scalar(text('SELECT relpersistence FROM pg_class WHERE relname=:name'),
                               {'name': keys.name}) == 'p'
        if restart:
            keys._server_start = None  # имитация смены postmaster даже при пустом ответе
        else:
            keys.add([{'id': 1}])
            with db.engine.begin() as conn:
                conn.execute(text(f'TRUNCATE "{temp_schema}"."{keys.name}"'))
        for operation in (keys.missing_rows, keys.mark_missing):
            with pytest.raises(RuntimeError, match='restarted|Incomplete full load keys'):
                operation(target, started, 'deleted')
        with db.engine.connect() as conn:
            assert conn.scalar(select(target.c.deleted)) is False


@pytest.mark.parametrize('strange', ['tmpkeys_не_время_Catalog_X', 'tmpkeysX240101120000_X_abcdef12',
                                     'tmpkeys_240101120000_X_backup', 'tmpkeys_240101120000_X_abcdef12_more'])
def test_a_table_that_is_not_ours_is_left_alone(db, temp_schema, strange):
    """Имя не разбирается — не наше дело: лучше оставить мусор, чем снести чужое."""
    from onecdc.full_load_keys import drop_orphaned_keys_tables
    with db.engine.begin() as conn:
        conn.execute(text(f'CREATE TABLE "{temp_schema}"."{strange}" (id int)'))

    assert drop_orphaned_keys_tables(db.engine, temp_schema) == []
    assert strange in inspect(db.engine).get_table_names(schema=temp_schema)
