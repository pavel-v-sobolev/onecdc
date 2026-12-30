"""
Оффлайн-тесты реестра объектов onecdc_metadata_objects (внутри MetadataReader).
Проверяют синхронизацию с $metadata (dbmerge delete — пропавшие объекты удаляются из реестра)
и флаги полной выгрузки (require/list/mark). Ключ реестра — полное имя объекта (object_full_name).
Без живой 1С, но с локальным PostgreSQL (см. conftest.py).
"""

import logging

import pytest
from sqlalchemy import func, inspect, select, text, update

from onecdc import FullLoadRequestError, request_full_load
from onecdc.metadata_reader import MetadataReader


def _reader(db):
    return MetadataReader("http://x", engine=db.engine, schema=db.schema)


def _row(reader, object_full_name):
    t = reader.objects_table
    with reader.engine.connect() as c:
        return c.execute(select(t).where(t.c.object_full_name == object_full_name)).mappings().first()


def test_request_full_load_selects_seen_available_objects(db, caplog):
    reader = _reader(db)
    seen, absent, manual = 'Catalog_A', 'Catalog_B', 'Catalog_C'
    reader._sync_objects([seen, absent, manual])
    reader.record_cdc_objects({seen, absent})
    reader.mark_full_loaded(manual)
    reader._sync_objects([seen, manual])
    assert request_full_load(db.engine, [], schema=db.schema) == []
    with pytest.raises(FullLoadRequestError, match=absent):
        request_full_load(db.engine, [absent, manual], schema=db.schema)
    assert not reader.list_full_load_required()
    with caplog.at_level(logging.INFO, logger='onecdc'):
        assert request_full_load(db.engine, schema=db.schema) == [seen]
    assert f'Full load requested for 1 objects: {seen}' in caplog.text
    assert reader.list_full_load_required() == [seen]
    assert request_full_load(db.engine, manual, schema=db.schema) == [manual]
    assert _row(reader, manual).received_via_cdc is False
    reader._sync_objects([seen, absent, manual])
    assert request_full_load(db.engine, schema=db.schema) == [seen, absent]


def test_request_full_load_preserves_order_during_load(db):
    reader = _reader(db)
    name = 'Catalog_A'
    reader._sync_objects([name])
    reader.require_full_load(name, reason='first')
    _, started = reader.start_full_load(name)
    request_full_load(db.engine, [name], schema=db.schema, reason='second')
    assert _row(reader, name).full_load_request_reason == 'first\nsecond'
    reader.mark_full_loaded(name, started_at=started, initial_reason='first')
    assert reader.list_full_load_required() == [name]


def test_missing_registry_entry_does_not_block_other_orders(db, monkeypatch):
    reader = _reader(db)
    ready, missing = 'Catalog_A', 'Catalog_B'
    reader._sync_objects([ready])
    monkeypatch.setattr(reader, 'get_metadata', lambda: None)
    deferred = set()

    assert reader.request_new_objects([ready, missing], enabled=True, reason='CDC',
                                      deferred=deferred) == {ready}
    assert deferred == {missing}
    assert reader.list_full_load_required() == [ready]


def test_migrate_pending_cdc_orders_once(db):
    names = ['Catalog_A', 'Catalog_B', 'Catalog_C', 'Catalog_D']
    reader = _reader(db)
    reader._sync_objects(names)
    reader.require_full_load(names[1], reason='manual')
    reader.mark_full_loaded(names[2])
    table = f'"{db.schema}".onecdc_metadata_objects'
    with db.engine.begin() as conn:
        conn.execute(text(f'ALTER TABLE {table} ADD COLUMN pending_cdc_message integer'))
        conn.execute(text(f"UPDATE {table} SET pending_cdc_message = 17 WHERE object_full_name <> 'Catalog_D'"))
    reader = _reader(db)
    reader._sync_objects(names)
    assert 'pending_cdc_message' not in reader.objects_table.c
    assert 'pending_cdc_message' not in {c['name'] for c in inspect(db.engine).get_columns(
        'onecdc_metadata_objects', schema=db.schema)}
    order = _row(reader, names[0])
    assert order['full_load_requested_at'] and '17' in order['full_load_request_reason']
    assert _row(reader, names[1])['full_load_request_reason'] == 'manual'
    reader._sync_objects(names)
    assert set(reader.list_full_load_required()) == set(names[:2])
    assert _row(reader, names[0])['full_load_requested_at'] == order['full_load_requested_at']


def test_request_timestamp_migration_keeps_pending_flag(db):
    reader = _reader(db)
    name = 'Catalog_A'
    reader._sync_objects([name])
    reader.require_full_load(name)
    table_name = f'"{db.schema}".onecdc_metadata_objects'
    with db.engine.begin() as conn:
        conn.execute(text(f'ALTER TABLE {table_name} DROP COLUMN full_load_requested_at, '
                          'DROP COLUMN full_load_request_reason, DROP COLUMN last_full_load_reason'))

    # Новый процесс открывает реестр старой версии через обычную синхронизацию.
    reader = _reader(db)
    reader._sync_objects([name])
    assert reader.list_full_load_required() == [name]
    assert _row(reader, name)['full_load_requested_at'] is None
    assert reader.objects_table.c.full_load_requested_at.type.timezone
    assert _row(reader, name)['full_load_request_reason'] is None
    reader.mark_full_loaded(name, reason='old request')
    reader.require_full_load(name, reason='new request')
    reader._sync_objects([name])
    row = _row(reader, name)
    assert row['last_full_load_reason'] == 'old request'
    assert row['full_load_request_reason'] == 'new request'


def test_request_at_exact_start_survives_completion_and_metadata_sync(db):
    reader = _reader(db)
    name = 'Catalog_A'
    reader._sync_objects([name])
    table = reader.objects_table
    with db.engine.begin() as conn:
        started_at = conn.scalar(select(func.clock_timestamp()))
        conn.execute(update(table).where(table.c.object_full_name == name)
                     .values(full_load_is_required=True, full_load_requested_at=started_at))

    reader._sync_objects([name])
    reader.mark_full_loaded(name, rows_modified=7, minutes=1.5, started_at=started_at)

    row = _row(reader, name)
    assert row['full_load_requested_at'] == started_at
    assert row['full_load_is_required'] is True
    assert row['last_full_load_dt'] is not None
    assert row['last_full_load_rows_modified'] == 7
    assert row['last_full_load_minutes'] == 1.5


def test_a_vanished_object_is_marked_not_deleted(db):
    """
    Строку реестра НЕ удаляем: в ней лежит состояние выгрузки — захват, история, заказ, метрики.

    Удаление уносило всё это разом, а объект пропадает из $metadata не только навсегда: состав
    OData переустанавливают внешней обработкой, и на секунды публикация неполна. Захват при этом
    держит один процесс, а строку удаляет другой — и первый не узнаёт, его heartbeat обновляет
    ноль строк молча.
    """
    reader = _reader(db)
    reader._sync_objects(["Catalog_A", "Document_B"])
    assert _row(reader, "Catalog_A")["object_type"] == "Catalog"
    assert _row(reader, "Document_B")['absent_from_metadata'] in (False, 0)

    reader._sync_objects(["Catalog_A"])             # Document_B пропал из метаданных

    row = _row(reader, "Document_B")
    assert row is not None, 'строка удалена вместе с состоянием выгрузки'
    assert row['absent_from_metadata'] in (True, 1)
    assert _row(reader, "Catalog_A")['absent_from_metadata'] in (False, 0)

    reader._sync_objects(["Catalog_A", "Document_B"])   # вернулся в публикацию
    assert _row(reader, "Document_B")['absent_from_metadata'] in (False, 0), 'пометка не снялась'


def test_the_state_of_a_vanished_object_survives(db):
    # Главное, ради чего пометка и заведена: захват и история переживают исчезновение объекта.
    from onecdc.full_load_claim import FullLoadClaim
    from dbmerge import MergeTracker

    reader = _reader(db)
    reader._sync_objects(["Catalog_A", "Document_B"])
    with MergeTracker(db.engine, schema=db.schema, owner='процесс-1') as tracker:
        claim = FullLoadClaim(tracker, reader, db.schema)
        with claim.hold('Document_B') as handle:
            assert handle is not None
            reader.mark_full_loaded("Document_B", rows_modified=7, minutes=1.5)
            reader._sync_objects(["Catalog_A"])
            row = _row(reader, "Document_B")
            assert row["full_load_owner"] == claim.marker(handle)
            assert row["last_full_load_dt"] is not None
            assert row["last_full_load_rows_modified"] == 7
            assert "Document_B" in claim.live_claims()


def test_require_full_load_if_new(db):
    reader = _reader(db)
    reader._sync_objects(["Catalog_A"])             # первая sync создаёт таблицу

    # Существующий, ещё не выгружавшийся → флаг ставится.
    reader.require_full_load_if_new("Catalog_A")
    assert _row(reader, "Catalog_A")["full_load_is_required"] in (True, 1)

    # После успешной выгрузки повторный приход НЕ требует выгрузки заново.
    reader.mark_full_loaded("Catalog_A")
    reader.require_full_load_if_new("Catalog_A")
    row = _row(reader, "Catalog_A")
    assert row["full_load_is_required"] in (False, 0)
    assert row["last_full_load_dt"] is not None


def test_require_full_load_if_new_reloads_unknown(db, monkeypatch):
    reader = _reader(db)
    reader._sync_objects(["Catalog_A"])

    # Объект пришёл в пакете, но его ещё нет в реестре → require_full_load_if_new перечитывает
    # метаданные (здесь стаб вместо сети: sync заводит строку), затем помечает на выгрузку.
    monkeypatch.setattr(reader, "get_metadata",
                        lambda: reader._sync_objects(["Catalog_A", "Catalog_New"]))

    reader.require_full_load_if_new("Catalog_New")
    assert _row(reader, "Catalog_New")["full_load_is_required"] in (True, 1)


def test_mark_full_loaded_keyed_by_full_name(db):
    # Отметка и список полной выгрузки работают по полному имени (object_full_name).
    reader = _reader(db)
    reader._sync_objects(["Document_Sales", "AccumulationRegister_Sales"])
    reader.require_full_load_if_new("Document_Sales")
    reader.require_full_load_if_new("AccumulationRegister_Sales")

    reader.mark_full_loaded("Document_Sales")       # выгружен только документ

    assert _row(reader, "Document_Sales")["full_load_is_required"] in (False, 0)
    assert _row(reader, "AccumulationRegister_Sales")["full_load_is_required"] in (True, 1)
    assert reader.list_full_load_required() == ["AccumulationRegister_Sales"]


def test_list_full_load_required_without_a_registry(db):
    """
    Реестра может не быть вовсе: его заводит первая синхронизация метаданных, а процесс способен
    до неё не дойти — так живёт второй репликатор на занятом узле обмена. Спрашивать очередь
    выгрузок у него всё равно будут, и ответ тут пустой список, а не исключение.
    """
    reader = _reader(db)

    assert reader.objects_table is None, 'метаданные ещё не читались'
    assert reader.list_full_load_required() == []


def test_list_full_load_required_excludes_done_and_absent(db):
    reader = _reader(db)
    reader._sync_objects(["Catalog_A", "Document_B", "Catalog_C"])
    reader.require_full_load_if_new("Catalog_A")    # требуется
    reader.require_full_load_if_new("Document_B")   # требуется, но станет удалённым
    reader.mark_full_loaded("Catalog_C")            # уже выгружен → не требуется

    reader._sync_objects(["Catalog_A", "Catalog_C"])  # Document_B помечен отсутствующим

    # Выгружать отсутствующий объект негде — 1С его не отдаст. Заказ при этом не снимаем:
    # вернётся объект в публикацию — вернётся и он.
    assert reader.list_full_load_required() == ["Catalog_A"]
    reader._sync_objects(["Catalog_A", "Document_B", "Catalog_C"])
    assert sorted(reader.list_full_load_required()) == ["Catalog_A", "Document_B"]
