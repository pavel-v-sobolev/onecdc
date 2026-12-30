"""
Оффлайн-тесты межпроцессного захвата объекта под полную выгрузку (full_load_claim).

Два процесса изображаются двумя экземплярами Replicator над одной базой: множества занятых
объектов в памяти у них разные, поэтому развести их может только общая аренда dbmerge.
"""

from concurrent.futures import ThreadPoolExecutor

import pytest
from dbmerge import LeaseLost
from sqlalchemy import select, text, update

from onecdc.metadata_reader import MetadataObject
from onecdc.replicator import Replicator
from conftest import TEST_QUEUE_GUID

OBJECT = "Catalog_X"


def _replicator(db):
    rep = Replicator(odata_url="http://x", odata_auth=None, exchange_name="E",
                     queue_guid=TEST_QUEUE_GUID, engine=db.engine, db_schema=db.schema)
    db.resources.callback(rep.close)
    rep.metadata.is_loaded = True
    rep.metadata[OBJECT] = MetadataObject(OBJECT, {"Ref_Key": "Guid"}, {"Ref_Key": "Guid"})
    # Реестр объектов заводит синхронизация метаданных — в тестах зовём её напрямую, без сети.
    rep.metadata._sync_objects([OBJECT])
    return rep


def _owner(rep):
    table = rep.metadata.objects_table
    with rep.engine.connect() as conn:
        return conn.execute(select(table.c.full_load_owner)
                            .where(table.c.object_full_name == OBJECT)).scalar()


def _expire(rep, name=OBJECT):
    table = rep.tracker.table
    key = 'lease:' + rep._full_load_claim.resource(name)
    with rep.engine.begin() as conn:
        assert conn.execute(update(table).where(table.c.table_name == key)
                            .values(heartbeat_at=text("now() - interval '1 day'"))).rowcount == 1


def test_close_stops_full_load_and_tracker_heartbeats(db):
    with _replicator(db) as rep:
        with rep.claim_full_load(OBJECT) as claimed:
            assert claimed
        rep.tracker.exec(lambda: False, destination=(db.schema, OBJECT))
    for component in (rep.tracker._lease, rep.tracker):
        assert component._closed.is_set()
        thread = component._heartbeat_thread
        assert thread is None or not thread.is_alive()


def test_exclusion_across_processes_threads_and_nested_calls(db):
    with _replicator(db) as first, _replicator(db) as second, ThreadPoolExecutor(1) as pool:
        def attempt(rep):
            with rep.claim_full_load(OBJECT) as claimed:
                return claimed
        with first.claim_full_load(OBJECT) as claimed:
            assert claimed and _owner(first)
            assert not attempt(second)
            assert not attempt(first)
            assert not pool.submit(attempt, first).result(timeout=5)
            assert second._full_load_claim.live_claims() == {OBJECT}
        assert attempt(second)
        assert _owner(first) is None


def test_stale_cleanup_leaves_successor_alone(db):
    with _replicator(db) as first, _replicator(db) as second:
        from contextlib import ExitStack
        with ExitStack() as stack:
            with pytest.raises(LeaseLost):
                with first._full_load_claim.hold(OBJECT) as old:
                    _expire(first)
                    assert not first._full_load_claim.live_claims()
                    new = stack.enter_context(second._full_load_claim.hold(OBJECT))
                    assert new and new.token != old.token
            new.check()
            assert _owner(first) == second._full_load_claim.marker(new)


def test_no_revival_or_false_completion_with_live_neighbour(db):
    with _replicator(db) as rep:
        rep.metadata.require_full_load(OBJECT, reason='retry me')
        def lose(name, **kwargs):
            _expire(rep)
            return 7
        rep._load_object = lose
        with rep.tracker.lease(rep._full_load_claim.resource('Catalog_Y')) as neighbour:
            with pytest.raises(LeaseLost):
                rep.full_load(OBJECT)
            neighbour.check()
        assert rep.metadata.list_full_load_required() == [OBJECT]
        assert not rep.metadata.was_fully_loaded(OBJECT)
        with db.engine.connect() as conn:
            status = conn.scalar(text(f'SELECT status FROM "{db.schema}".onecdc_replicator_log'))
            assert status == 'failed'


def test_without_registry_or_unknown_object(db, caplog):
    with _replicator(db) as rep:
        rep.metadata['Catalog_НетТакого'] = MetadataObject('Catalog_НетТакого', {'Ref_Key': 'Guid'},
                                                          {'Ref_Key': 'Guid'})
        with rep.claim_full_load('Catalog_НетТакого') as claimed:
            assert not claimed
        assert 'not in the object registry' in caplog.text
        rep.metadata.objects_table = None
        with rep.claim_full_load(OBJECT) as claimed:
            assert not claimed


# --- full_load занимает объект сам (CDC-33) -----------------------------------------------------

def _stub_reading(rep, loaded):
    """Подменяет чтение под full_load: проверяем заслон, а не постраничный разбор."""
    rep._load_object = lambda name, **kw: loaded.append(name) or 7


def test_full_load_does_not_duplicate_work_of_another_process(db, caplog):
    """
    Пользователю не нужно ничего знать про захват: он зовёт full_load. Если тот же объект прямо
    сейчас выгружает кто-то другой, работа не дублируется — самая дорогая операция для 1С.
    """
    import logging

    first, second = _replicator(db), _replicator(db)
    loaded = []
    _stub_reading(second, loaded)

    with first.claim_full_load(OBJECT) as claimed:
        assert claimed
        with caplog.at_level(logging.WARNING, logger='onecdc.replicator'):
            assert second.full_load(OBJECT) == 0, 'изменить мы ничего не изменили'

    assert loaded == [], 'выгрузка не должна была пойти'
    assert 'already running elsewhere' in '\n'.join(r.getMessage() for r in caplog.records)


def test_the_object_is_released_after_the_load(db):
    """Захват живёт ровно на время выгрузки: следующий вызов должен пройти."""
    rep = _replicator(db)
    loaded = []
    _stub_reading(rep, loaded)

    assert rep.full_load(OBJECT) == 7
    assert _owner(rep) is None, 'захват не снят'
    assert rep.full_load(OBJECT) == 7, 'второй прогон упёрся в собственный захват'
    assert loaded == [OBJECT, OBJECT]


def test_those_who_keep_score_can_tell_busy_from_no_changes(db):
    """
    Фоновому воркеру и расписанию ответ 0 не годится: отметить объект выгруженным, не выгрузив
    его, значит снять заказ и больше к нему не вернуться. Для них — исключение.
    """
    from onecdc.replicator import FullLoadBusy

    first, second = _replicator(db), _replicator(db)
    _stub_reading(second, [])

    with first.claim_full_load(OBJECT):
        with pytest.raises(FullLoadBusy, match=OBJECT):
            second.full_load(OBJECT, skip_if_busy=False)


def test_the_heartbeat_does_not_compete_with_the_pages_for_connections(db):
    """
    Отметка живости идёт отдельным пулом. Самая частая причина ложного истечения — не смерть
    процесса, а то, что потоку отметки не досталось соединения: страницы выгрузки разобрали пул
    целиком. Здесь цена этого выше всего — захват живого процесса достаётся чужому расписанию, и
    1С делает ту же работу дважды.

    Пул берём свой и крошечный: занимать общий тестовый значило бы подвесить соседние тесты.
    """
    from sqlalchemy import create_engine

    # Два соединения: одного не хватает даже на подготовку реестра (dbmerge держит своё под
    # промежуточную таблицу). Дальше занимаем оба — это и есть «страницы разобрали пул».
    engine = create_engine(db.engine.url.render_as_string(hide_password=False),
                           pool_size=2, max_overflow=0, pool_timeout=1)
    rep = Replicator(odata_url="http://x", odata_auth=None, engine=engine,
                     exchange_name="E", queue_guid=TEST_QUEUE_GUID, db_schema=db.schema)
    rep.metadata.is_loaded = True
    rep.metadata[OBJECT] = MetadataObject(OBJECT, {"Ref_Key": "Guid"}, {"Ref_Key": "Guid"})
    rep.metadata._sync_objects([OBJECT])
    try:
        assert rep.tracker.heartbeat_engine is not engine
        with rep._full_load_claim.hold(OBJECT) as handle:
            with engine.connect(), engine.connect():
                handle.check()
            assert _owner(rep) == rep._full_load_claim.marker(handle)
    finally:
        rep.close()
        engine.dispose()
