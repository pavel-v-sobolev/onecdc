"""
Оффлайн-тесты пометки строк, пропавших из 1С (full_load(mark_missing=True)).

Без живой 1С: чтение страниц подменяется, всё остальное — настоящее, включая запись в БД, таблицу
ключей прогона и финальный UPDATE. Проверяется то, ради чего механизм и сделан: строка, которой в
1С больше нет, помечается (а не удаляется), свежую строку пометка не трогает, а при выгрузке за
период кандидат сперва перепроверяется в 1С — из окна он мог уехать, а не исчезнуть.
"""

import re
from datetime import date, datetime, timedelta

import pytest
from sqlalchemy import MetaData, Table, select, text

from onecdc import DataObject
from onecdc.data_reader import DataReader
from onecdc.metadata_reader import MetadataObject
from onecdc.replicator import Replicator
from conftest import TEST_QUEUE_GUID

CATALOG = "Catalog_X"
REGISTER = "InformationRegister_R"


def _replicator(db, *, tracker=None):
    rep = Replicator(odata_url="http://x", odata_auth=None, exchange_name="E",
                     queue_guid=TEST_QUEUE_GUID, engine=db.engine, db_schema=db.schema,
                     tracker=tracker)
    db.resources.callback(rep.close)
    rep.metadata.is_loaded = True
    rep.metadata[CATALOG] = MetadataObject(
        CATALOG, {"Ref_Key": "String", "Val": "String", "Date": "DateTime"},
        {"Ref_Key": "String"}, object_key=None)
    # Независимый регистр сведений: ключ составной, регистратора нет — сегодня у него нет вообще
    # никакого механизма удаления, поэтому он здесь и проверяется.
    rep.metadata[REGISTER] = MetadataObject(
        REGISTER, {"Period": "String", "Sklad": "String", "Kolichestvo": "Int64"},
        {"Period": "String", "Sklad": "String"}, object_key=None,
        dimensions=["Sklad"], resources=["Kolichestvo"])
    return rep


def _record(**fields):
    """Запись в том виде, в каком её отдаёт reader: со спец-полями."""
    return {**fields, "is_deleted_or_empty": False, "exchange_message_no": 0}


def _pages(rep, object_name, monkeypatch, pages, recheck_answer=None):
    """
    Подменяет чтение страниц: pages — список списков записей, по одной странице на вызов.

    recheck_answer оставлен ради одного: в calls["recheck"] копятся запросы без $top, то есть те,
    которыми шла перепроверка кандидатов. Она убрана, и тесты проверяют, что таких запросов нет.
    """
    meta = rep.metadata[object_name]
    remaining = list(pages)
    calls = {"pages": 0, "recheck": []}

    def fake_read_object(self, name, top=None, key_fields=None,
                         extra_filter=None, skip=None):
        if top is None:
            # Перепроверка кандидатов: без $top и с фильтром по ключам.
            calls["recheck"].append(extra_filter)
            records = list(recheck_answer or [])
        else:
            calls["pages"] += 1
            records = remaining.pop(0) if remaining else []
        self.clear()
        self[name] = DataObject(meta, [dict(r) for r in records])
        return len(records)

    monkeypatch.setattr(DataReader, "read_object", fake_read_object)
    # Границы периода эти тесты не проверяют: без них выгрузка идёт одной выборкой, как и до
    # нарезки на периоды (см. Replicator._period_partitions).
    monkeypatch.setattr(DataReader, "read_date_bound", lambda *a, **k: None)
    return calls


def _rows(db, table_name):
    tbl = Table(table_name, MetaData(), schema=db.schema, autoload_with=db.engine)
    with db.engine.connect() as conn:
        return {r["Ref_Key"] if "Ref_Key" in r else (r["Period"], r["Sklad"]): dict(r)
                for r in conn.execute(select(tbl)).mappings()}


@pytest.mark.parametrize('operation', ['insert', 'update', 'mark'])
def test_lost_token_rolls_back_in_flight_write(db, monkeypatch, operation):
    from dbmerge import LeaseLost
    from sqlalchemy import event

    with _replicator(db) as rep:
        rep.metadata._sync_objects([CATALOG, REGISTER])
        rep.writer.save(CATALOG, DataObject(rep.metadata[CATALOG], [_record(Ref_Key='a', Val='old')]))
        before = _rows(db, CATALOG)
        rep.metadata.require_full_load(CATALOG, reason='retry')
        rows = [] if operation == 'mark' else [_record(Ref_Key='b' if operation == 'insert' else 'a', Val='new')]
        _pages(rep, CATALOG, monkeypatch, [rows])
        fired = []

        def expire(conn, cursor, statement, params, context, many):
            verb = 'INSERT INTO' if operation == 'insert' else 'UPDATE'
            if fired or not statement.startswith(verb) or f'."{CATALOG}"' not in statement.split(' ', 3)[
                    2 if operation == 'insert' else 1]:
                return
            fired.append(True)
            t = rep.tracker.table
            with db.engine.begin() as other:
                other.execute(t.update().where(t.c.table_name == 'lease:' + rep._full_load_handle().name)
                              .values(heartbeat_at=text("now() - interval '1 day'")))

        event.listen(db.engine, 'after_cursor_execute', expire)
        try:
            with rep.claim_full_load(REGISTER) as neighbour:
                assert neighbour
                with pytest.raises(LeaseLost):
                    rep.full_load(CATALOG)
        finally:
            event.remove(db.engine, 'after_cursor_execute', expire)
        assert fired and _rows(db, CATALOG) == before
        assert rep.metadata.list_full_load_required() == [CATALOG]


def test_row_gone_from_1c_is_marked(db, monkeypatch):
    rep = _replicator(db)
    alive = [_record(Ref_Key="a", Val="1"), _record(Ref_Key="b", Val="2")]
    _pages(rep, CATALOG, monkeypatch, [alive])
    rep.full_load(CATALOG, batch_size=10)
    before = _rows(db, CATALOG)

    # Второй прогон: "b" из 1С исчез (удалён физически — в обмен такое не приходит).
    _pages(rep, CATALOG, monkeypatch, [[_record(Ref_Key="a", Val="1")]])
    rep.full_load(CATALOG, batch_size=10, mark_missing=True)

    after = _rows(db, CATALOG)
    assert after["b"]["is_deleted_or_empty"] is True
    # Помечена, а не удалена, и merged_on поднят — иначе обработчик события не увидит.
    assert after["b"]["merged_on"] > before["b"]["merged_on"]
    assert after["a"]["is_deleted_or_empty"] is False
    assert after["a"]["merged_on"] == before["a"]["merged_on"]


@pytest.mark.parametrize('known_key', [True, False])
def test_partial_page_protects_old_data_and_continues(db, monkeypatch, known_key):
    with _replicator(db) as rep:
        rep.metadata._sync_objects(list(rep.metadata))
        rep.metadata.require_full_load(CATALOG)
        rep.writer.save(CATALOG, DataObject(rep.metadata[CATALOG], [
            _record(Ref_Key=k, Val='old', Date=datetime(2025, 1, 1)) for k in ('a', 'b', 'c')]))
        monkeypatch.setattr(rep.metadata, 'get_metadata', lambda **kw: None)

        def entry(key, date):
            ref = f'<d:Ref_Key>{key}</d:Ref_Key>' if key else ''
            return (f'<entry><category term="StandardODATA.{CATALOG}"/><content><m:properties>'
                    f'{ref}<d:Val>new</d:Val><d:Date>{date}</d:Date></m:properties></content></entry>')

        pages = iter([entry('b' if known_key else None, 'bad' if known_key else '2026-01-01'),
                      entry('a', '2026-01-01'), ''])
        monkeypatch.setattr(DataReader, '_get_within_limit', lambda *a:
                            f'<feed xmlns:d="d" xmlns:m="m">{next(pages)}</feed>')
        rep.full_load(CATALOG, batch_size=1)
        rows = _rows(db, CATALOG)
        assert set(rows) == {'a', 'b', 'c'}
        assert rows['a']['Val'] == 'new'
        assert rows['b']['Val'] == 'old' and not rows['b']['is_deleted_or_empty']
        assert rows['c']['is_deleted_or_empty'] is known_key
        assert not rep.metadata.list_full_load_required()
        with db.engine.connect() as conn:
            event = conn.execute(select(rep.onecdc_replicator_log.table)).one()
        assert event.status == 'completed_with_errors' and event.skipped_entry_count == 1
        assert event.mark_missing_performed is known_key and event.error_message


def test_period_run_marks_only_rows_of_that_period(db, monkeypatch):
    """
    Выгрузка ЗА период читала только своё окно, поэтому и помечать вправе только его.

    Без ограничения кандидатом становилась бы вся остальная таблица, и от пометки её спасала бы
    одна перепроверка — запрос в 1С на каждую пачку ключей, на каждом ночном прогоне.
    """
    rep = _replicator(db)
    outside = _record(Ref_Key="jan", Val="1", Date=datetime(2026, 1, 15))
    inside = _record(Ref_Key="jun", Val="2", Date=datetime(2026, 6, 15))
    _pages(rep, CATALOG, monkeypatch, [[outside, inside]])
    rep.full_load(CATALOG, batch_size=10)

    # Июньское окно, и 1С отдаёт по нему пусто: июньская строка исчезла. Январская находится
    # за пределами окна — прогон её не видел и судить о ней не может.
    calls = _pages(rep, CATALOG, monkeypatch, [[]])
    rep.full_load(CATALOG, batch_size=10, date_field="Date",
                  date_from=date(2026, 6, 1), date_to=date(2026, 6, 30))

    rows = _rows(db, CATALOG)
    assert rows["jun"]["is_deleted_or_empty"] is True, 'строка окна исчезла — помечаем'
    assert rows["jan"]["is_deleted_or_empty"] is False, 'строку вне окна прогон не видел'
    assert len(calls["recheck"]) <= 1, 'перепроверяются только кандидаты окна, одной пачкой'


def test_marking_is_on_by_default(db, monkeypatch):
    # Умолчание — помечать. Выключенная пометка тихо ломает всё, что построено поверх: витрина
    # видит изменения по merged_on, а у неудалённой строки он не двигается.
    rep = _replicator(db)
    _pages(rep, CATALOG, monkeypatch, [[_record(Ref_Key="a", Val="1"), _record(Ref_Key="b", Val="2")]])
    rep.full_load(CATALOG, batch_size=10)

    _pages(rep, CATALOG, monkeypatch, [[_record(Ref_Key="a", Val="1")]])
    rep.full_load(CATALOG, batch_size=10)

    assert _rows(db, CATALOG)["b"]["is_deleted_or_empty"] is True


def test_marking_can_still_be_turned_off(db, monkeypatch):
    # Выключается только осознанно и только у full_load: у расписания такого параметра нет.
    rep = _replicator(db)
    _pages(rep, CATALOG, monkeypatch, [[_record(Ref_Key="a", Val="1"), _record(Ref_Key="b", Val="2")]])
    rep.full_load(CATALOG, batch_size=10)

    _pages(rep, CATALOG, monkeypatch, [[_record(Ref_Key="a", Val="1")]])
    rep.full_load(CATALOG, batch_size=10, mark_missing=False)

    assert _rows(db, CATALOG)["b"]["is_deleted_or_empty"] is False


def test_row_written_during_the_run_is_not_marked(db, monkeypatch):
    # Гонка с изменениями: строку переписали уже после старта прогона, в снимок она не попала.
    # Guard по merged_on тот же, что и у самой выгрузки: такую строку снимок не трогает.
    rep = _replicator(db)
    _pages(rep, CATALOG, monkeypatch, [[_record(Ref_Key="a", Val="1"), _record(Ref_Key="b", Val="2")]])
    rep.full_load(CATALOG, batch_size=10)
    with db.engine.begin() as conn:
        conn.execute(text(f'UPDATE "{db.schema}"."{CATALOG}" '
                          f"SET merged_on = now() + interval '1 hour' WHERE \"Ref_Key\" = 'b'"))

    _pages(rep, CATALOG, monkeypatch, [[_record(Ref_Key="a", Val="1")]])
    rep.full_load(CATALOG, batch_size=10, mark_missing=True)

    assert _rows(db, CATALOG)["b"]["is_deleted_or_empty"] is False


def test_a_row_that_moved_out_of_the_period_is_marked_anyway(db, monkeypatch):
    """
    Строка, уехавшая за пределы прочитанного, помечается удалённой — и это ожидаемое поведение.

    Раньше кандидатов переспрашивали в 1С по ключу. Спросить так можно только прямым адресом, а
    ответ «такого нет» приходит кодом 404 — и отличить его от отказа инфраструктуры можно лишь по
    телу ответа, которое веб-сервер волен подменить своей страницей (IIS так и делает по
    умолчанию). То есть правильность пометки зависела от настройки публикации, а на регистре по
    регистратору обходного пути нет: составной Recorder не фильтруется ничем.

    Поэтому переспрашивать перестали. Пометка снимается сама, когда строка поступит изменением
    (см. соседний тест) либо следующей выгрузкой её нового периода.
    """
    rep = _replicator(db)
    # Даты у строк настоящие и внутри читаемого периода: без них колонки Date в таблице не
    # возникает, а тогда пометку нечем ограничить и прогон за период от неё откажется
    # (см. test_a_period_run_refuses_to_mark_when_the_scope_cannot_be_built).
    _pages(rep, CATALOG, monkeypatch,
           [[_record(Ref_Key="a", Val="1", Date=datetime(2026, 7, 1)),
             _record(Ref_Key="b", Val="2", Date=datetime(2026, 7, 2))]])
    rep.full_load(CATALOG, batch_size=10)

    # Строка b жива в 1С, но уехала из читаемого периода — прогон её не видит. В БД при этом
    # лежит её прежняя дата, то есть в область пометки она попадает.
    calls = _pages(rep, CATALOG, monkeypatch,
                   [[_record(Ref_Key="a", Val="1", Date=datetime(2026, 7, 1))]])
    rep.full_load(CATALOG, batch_size=10, mark_missing=True,
                  date_field="Date", date_from=date(2026, 6, 1))

    assert _rows(db, CATALOG)["b"]["is_deleted_or_empty"] is True
    assert calls["recheck"] == [], 'запросов на перепроверку быть не должно'


def test_the_mark_is_lifted_when_the_row_arrives_with_changes(db, monkeypatch):
    """
    Обратная сторона отказа от перепроверки: ложная пометка обязана сниматься сама.

    На этом обещании всё и держится — объект, уехавший в другой период, это запись объекта в 1С,
    а значит регистрация в плане обмена и пакет изменений. Приехав, он перезаписывает строку, и
    пометка уходит вместе с остальными значениями.
    """
    rep = _replicator(db)
    _pages(rep, CATALOG, monkeypatch,
           [[_record(Ref_Key="a", Val="1", Date=datetime(2026, 7, 1)),
             _record(Ref_Key="b", Val="2", Date=datetime(2026, 7, 2))]])
    rep.full_load(CATALOG, batch_size=10)
    _pages(rep, CATALOG, monkeypatch,
           [[_record(Ref_Key="a", Val="1", Date=datetime(2026, 7, 1))]])
    rep.full_load(CATALOG, batch_size=10, mark_missing=True,
                  date_field="Date", date_from=date(2026, 6, 1))
    assert _rows(db, CATALOG)["b"]["is_deleted_or_empty"] is True

    # Тот же объект поступает изменением (номер пакета >= 1, как у потока изменений).
    rep.writer.save(CATALOG, DataObject(rep.metadata[CATALOG],
                                        [_record(Ref_Key="b", Val="2", exchange_message_no=7)]))

    assert _rows(db, CATALOG)["b"]["is_deleted_or_empty"] is False, 'пометка не снялась'


def test_independent_register_row_is_marked_and_resource_reset(db, monkeypatch):
    rep = _replicator(db)
    both = [_record(Period="2026-06-01", Sklad="s1", Kolichestvo=5),
            _record(Period="2026-06-01", Sklad="s2", Kolichestvo=7)]
    _pages(rep, REGISTER, monkeypatch, [both])
    rep.full_load(REGISTER, batch_size=10)

    _pages(rep, REGISTER, monkeypatch, [[both[0]]])
    rep.full_load(REGISTER, batch_size=10, mark_missing=True)

    gone = _rows(db, REGISTER)[("2026-06-01", "s2")]
    assert gone["is_deleted_or_empty"] is True
    # Ресурс гасится в NULL: SUM игнорирует NULL, и итог остаётся верным даже в запросе,
    # забывшем фильтр по is_deleted_or_empty.
    assert gone["Kolichestvo"] is None


def test_keys_table_is_dropped_after_the_run(db, monkeypatch):
    rep = _replicator(db)
    _pages(rep, CATALOG, monkeypatch, [[_record(Ref_Key="a", Val="1")]])
    rep.full_load(CATALOG, batch_size=10, mark_missing=True)

    with db.engine.connect() as conn:
        left = conn.execute(text("SELECT tablename FROM pg_tables WHERE schemaname = :s "
                                 "AND tablename LIKE 'tmpkeys%'"), {"s": db.schema}).all()
    assert left == []


def test_empty_object_without_table_is_not_a_failure(db, monkeypatch):
    # Объект пуст и в 1С, и в БД: таблицу создаёт первая сохранённая страница, а её не было.
    # Помечать нечего — прогон обязан пройти спокойно.
    rep = _replicator(db)
    _pages(rep, CATALOG, monkeypatch, [[]])

    assert rep.full_load(CATALOG, batch_size=10, mark_missing=True) == 0




# --- видно ли механизм в логе -----------------------------------------------------------------

def _marking_lines(caplog):
    """Строки про пометку пропавших, без пометки режима загрузки."""
    return [re.sub(r'^\[[^\]]+\] ', '', r.getMessage())
            for r in caplog.records
            if 'collected keys' in r.getMessage() or 'mark_missing is off' in r.getMessage()]


def _first_run(db, monkeypatch):
    """Прогон, после которого в БД лежат две строки, а в 1С останется одна."""
    rep = _replicator(db)
    _pages(rep, CATALOG, monkeypatch,
           [[_record(Ref_Key="a", Val="1"), _record(Ref_Key="b", Val="2")]])
    rep.full_load(CATALOG, batch_size=10)
    return rep


def _measured(caplog):
    """
    Ловим лог только измеряемого прогона. caplog собирает записи за весь тест, а at_level лишь
    меняет уровень, — без очистки в выборку попадала строка подготовительного прогона, и тест
    падал через раз: видно её или нет, зависело от того, поднял ли уровень логгера onecdc
    какой-то соседний тест раньше.
    """
    caplog.clear()
    return caplog.at_level('INFO', logger='onecdc')


def test_the_marking_reports_what_it_collected_and_what_it_marked(db, monkeypatch, caplog):
    """
    Пометка — единственное, что замечает физическое удаление в 1С, и по логу должно быть видно,
    что она отработала: сколько ключей собрал прогон и сколько строк в итоге погашено.
    """
    rep = _first_run(db, monkeypatch)
    _pages(rep, CATALOG, monkeypatch, [[_record(Ref_Key="a", Val="1")]])

    with _measured(caplog):
        rep.full_load(CATALOG, batch_size=10)

    assert _marking_lines(caplog) == [
        f'Full load of {CATALOG}: missing rows checked against 1 collected keys — '
        '1 rows marked deleted']


def test_zero_marked_is_reported_too(db, monkeypatch, caplog):
    """
    Ноль — нормальный исход: всё, что лежит в БД, нашлось и в 1С. Но по молчанию его не отличить
    от «механизм не отработал», а это разные новости.
    """
    rep = _first_run(db, monkeypatch)
    _pages(rep, CATALOG, monkeypatch,
           [[_record(Ref_Key="a", Val="1"), _record(Ref_Key="b", Val="2")]])

    with _measured(caplog):
        rep.full_load(CATALOG, batch_size=10)

    assert _marking_lines(caplog) == [
        f'Full load of {CATALOG}: missing rows checked against 2 collected keys — '
        '0 rows marked deleted']


def test_a_disabled_marking_says_so(db, monkeypatch, caplog):
    """Выключенная пометка обязана быть громкой: удалённые строки останутся в таблице навсегда."""
    rep = _first_run(db, monkeypatch)
    _pages(rep, CATALOG, monkeypatch, [[_record(Ref_Key="a", Val="1")]])

    with _measured(caplog):
        rep.full_load(CATALOG, batch_size=10, mark_missing=False)

    assert _marking_lines(caplog) == [
        f'Full load of {CATALOG}: mark_missing is off — rows gone from 1C will stay as they are']


def test_a_period_run_says_the_check_was_scoped(db, monkeypatch, caplog):
    """Выгрузка за период помечает только свой период, и низкий счёт объясняется именно этим."""
    with _first_run(db, monkeypatch) as rep:
        # Имитируем таблицу до появления Date в метаданных 1С.
        with db.engine.begin() as conn:
            conn.exec_driver_sql(f'ALTER TABLE "{db.schema}"."{CATALOG}" DROP COLUMN "Date"')
        rep.metadata._sync_objects(list(rep.metadata))
        _pages(rep, CATALOG, monkeypatch, [[_record(Ref_Key="a", Val="1", Date="2026-05-01")]])

        with _measured(caplog):
            rep.full_load(CATALOG, batch_size=10, date_field="Date",
                          date_from=date(2026, 1, 1), date_to=date(2026, 12, 31))

        assert 'within the loaded period' in _marking_lines(caplog)[0], _marking_lines(caplog)
        assert rep.metadata.list_full_load_required() == [CATALOG]


def test_a_period_run_refuses_to_mark_when_the_scope_cannot_be_built(db, monkeypatch, caplog):
    """
    Прогон за период обязан помечать только свой период. Колонки даты в целевой таблице может не
    оказаться — таблица старше поля в 1С, — и тогда ограничить пометку нечем: под неё попала бы
    вся таблица. Хуже всего при пустом ответе 1С: ключей ноль, и погашено было бы всё.
    """
    rep = _first_run(db, monkeypatch)
    # Поле Date в 1С есть, но таблица старше поля.
    with db.engine.begin() as conn:
        conn.exec_driver_sql(f'ALTER TABLE "{db.schema}"."{CATALOG}" DROP COLUMN "Date"')
    table = Table(CATALOG, MetaData(), schema=db.schema, autoload_with=db.engine)
    assert 'Date' not in table.c
    # 1С не отдала ничего — без области пометки это погасило бы всю таблицу.
    _pages(rep, CATALOG, monkeypatch, [[]])

    with _measured(caplog):
        rep.full_load(CATALOG, batch_size=10, date_field="Date",
                      date_from=date(2026, 1, 1), date_to=date(2026, 12, 31))

    assert all(not row['is_deleted_or_empty'] for row in _rows(db, CATALOG).values()), \
        'без области пометка обязана отказаться, а не гасить всё'
    refusals = [r for r in caplog.records if 'refusing to mark missing rows' in r.getMessage()]
    assert len(refusals) == 1 and refusals[0].levelname == 'ERROR'


def test_a_full_run_still_marks_without_a_date_column(db, monkeypatch, caplog):
    """Отказ — только у прогона за период. Прогон без границ прочитал объект целиком, и кандидатом
    законно становится вся таблица: колонка даты ему не нужна."""
    rep = _first_run(db, monkeypatch)
    _pages(rep, CATALOG, monkeypatch, [[_record(Ref_Key="a", Val="1")]])

    with _measured(caplog):
        rep.full_load(CATALOG, batch_size=10)

    assert _rows(db, CATALOG)["b"]['is_deleted_or_empty'] is True
