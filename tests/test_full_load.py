"""
Оффлайн-тест постраничной полной выгрузки Replicator.full_load. Без живой 1С: чтение страниц
подменяется (read_object), проверяется логика цикла — постраничная пагинация ($skip), условие
останова, сохранение в режиме полной выгрузки (full_load_started_at) для каждого объекта страницы
и одна строка в onecdc_replicator_log.
"""

import re
import uuid
from datetime import date, datetime, timedelta

import pytest
import requests
from sqlalchemy import select, update
from dbmerge import mergeResult

from onecdc import DataObject, FullLoadCron
from onecdc.data_reader import DataReader
from onecdc.metadata_reader import MetadataObject, MetadataReader
from onecdc.common_functions import ResponseTooLargeError
from onecdc.replicator import (FULL_LOAD_EMPTY_WINDOWS_TO_STOP,
                              FULL_LOAD_PARTITION_MAX_PAGES, FullLoadBusy, Replicator)
from onecdc.stop_signal import StopSignal
from conftest import FakeResponseMixin, TEST_QUEUE_GUID

# Нулевой результат merge — writer.save в тестах замокан, но full_load агрегирует его результат.
_ZERO_RESULT = mergeResult(0, 0, 0, 0, 0.0, 0.0, 0.0, 0.0, 0.0)


def _response(status_code: int):
    """Минимальный requests.Response с нужным кодом — для HTTPError в стабах read_object."""
    response = requests.Response()
    response.status_code = status_code
    return response


def _replicator(db):
    engine = db.engine
    rep = Replicator(odata_url="http://x", odata_auth=None,
                     exchange_name="E", queue_guid=TEST_QUEUE_GUID, engine=engine, db_schema=db.schema)
    db.resources.callback(rep.close)
    # Метаданные «уже загружены» — full_load не пойдёт в сеть; primary_key даёт $orderby.
    rep.metadata.is_loaded = True
    # Date в полях — чтобы date_field проходил проверку существования (full_load разрешает имя
    # поля по метаданным, принимая и имя 1С, и имя колонки в БД).
    rep.metadata["Catalog_X"] = MetadataObject("Catalog_X",
                                               {"Ref_Key": "Guid", "Date": "DateTime"},
                                               {"Ref_Key": "Guid"}, object_key=None)
    return rep


def test_full_load_paging(db, monkeypatch):
    # Страницы берутся смещением $skip — единственным способом (см. DataReader.read_object).
    rep = _replicator(db)
    meta = rep.metadata["Catalog_X"]
    pages = iter([2, 2, 1])      # batch_size=2: две полные страницы и хвост → останов
    calls = []
    counter = {"v": 0}

    def fake_read_object(self, object_name, top=None, key_fields=None,
                         extra_filter=None, skip=None):
        calls.append({"top": top, "key_fields": key_fields, "skip": skip})
        n = next(pages)
        keys = []
        for _ in range(n):       # детерминированно возрастающие Ref_Key
            counter["v"] += 1
            keys.append(uuid.UUID(int=counter["v"]))
        self.clear()
        self[object_name] = DataObject(meta, [{"Ref_Key": k} for k in keys])
        return n

    monkeypatch.setattr(DataReader, "read_object", fake_read_object)

    saved = []
    def fake_save(name, obj, full_load_started_at=None):
        saved.append((name, obj.data_length, full_load_started_at))
        return _ZERO_RESULT
    rep.writer.save = fake_save

    rep.full_load("Catalog_X", batch_size=2)

    # $skip растёт на размер выданной страницы.
    assert [c["skip"] for c in calls] == [0, 2, 4]
    assert all(c["top"] == 2 for c in calls)
    assert all(c["key_fields"] == ["Ref_Key"] for c in calls)
    # каждая страница сохранена в режиме полной выгрузки, и отметка у неё своя: guard'ы снимка
    # спрашивают «не переписали ли строку после того, как мы прочитали эти данные», а данные
    # читаются постранично. С общей отметкой на прогон группа, разрезанная границей страниц,
    # блокировала сама себя — её остаток молча не вставлялся. Всего 2+2+1 записей.
    assert all(s[2] is not None for s in saved)
    assert len({s[2] for s in saved}) == len(saved)
    assert [s[2] for s in saved] == sorted(s[2] for s in saved)
    assert sum(s[1] for s in saved) == 5

    # одна строка лога: это не пакет обмена (message_no=NULL), загрузка завершена (finished_at set).
    log = rep.onecdc_replicator_log.table
    with rep.engine.connect() as conn:
        rows = conn.execute(select(log.c.object, log.c.message_no, log.c.finished_at)).all()
    assert len(rows) == 1
    assert rows[0].object == "Catalog_X" and rows[0].message_no is None
    assert rows[0].finished_at is not None


def test_full_load_register_paging(db, monkeypatch):
    # Регистр: сортировка по Recorder, но Recorder — ссылка, поэтому страницы через $skip.
    rep = _replicator(db)
    rep.metadata["AccumulationRegister_R"] = MetadataObject(
        "AccumulationRegister_R", {"Recorder": "Guid"},
        {"Recorder": "Guid", "LineNumber": "Int64", "Recorder_Type": "String"},
        object_key=["Recorder", "Recorder_Type"])
    meta = rep.metadata["AccumulationRegister_R"]
    pages = iter([2, 1])
    calls = []
    counter = {"v": 0}

    def fake_read_object(self, object_name, top=None, key_fields=None,
                         extra_filter=None, skip=None):
        calls.append({"key_fields": key_fields, "skip": skip})
        n = next(pages)
        recs = []
        for _ in range(n):
            counter["v"] += 1
            recs.append(uuid.UUID(int=counter["v"]))
        self.clear()
        # две строки движений на регистратора — страница считается по entry (наборам), не по строкам.
        # Все поля ключа, а не только читаемые страницей: по ключу собирается снимок прогона
        # (пометка пропавших строк включена по умолчанию).
        self[object_name] = DataObject(meta, [{"Recorder": r, "LineNumber": ln,
                                                 "Recorder_Type": "StandardODATA.Document_X"}
                                                for r in recs for ln in (1, 2)])
        return n

    monkeypatch.setattr(DataReader, "read_object", fake_read_object)
    rep.writer.save = lambda name, obj, full_load_started_at=None: _ZERO_RESULT

    rep.full_load("AccumulationRegister_R", batch_size=2)

    assert all(c["key_fields"] == ["Recorder"] for c in calls)
    assert [c["skip"] for c in calls] == [0, 2]


def test_full_load_key_recorder_key(db):
    # Регистр с единственным типом регистратора: 1С отдаёт Recorder_Key (Guid) вместо
    # Recorder/Recorder_Type — сортировать страницы всё равно надо по регистратору, а не по
    # составному ключу: одна entry = набор записей, и страница не должна рвать набор.
    rep = _replicator(db)
    rep.metadata["InformationRegister_R"] = MetadataObject(
        "InformationRegister_R", {"Recorder_Key": "Guid", "Period": "DateTime"},
        {"Recorder_Key": "Guid", "Period": "DateTime"}, object_key=["Recorder_Key"])

    assert rep._full_load_key("InformationRegister_R") == ["Recorder_Key"]


def _failing_above(limit, calls):
    """Стаб read_object: страницы больше limit сервер не отдаёт, остальные — пустые."""
    def fake_read_object(self, object_name, top=None, key_fields=None,
                         extra_filter=None, skip=None):
        calls.append({"top": top, "skip": skip})
        if top > limit:
            raise requests.HTTPError("500", response=_response(500))
        self.clear()
        return 0
    return fake_read_object


def test_full_load_shrinks_to_single_entry(db, monkeypatch):
    # entry неделима (набор движений регистратора — мегабайты), поэтому уменьшаем вплоть до 1.
    # Смещение при этом не сдвигается: повторяем ту же страницу, а не следующую.
    rep = _replicator(db)
    calls = []
    monkeypatch.setattr(DataReader, "read_object", _failing_above(1, calls))
    rep.writer.save = lambda name, obj, full_load_started_at=None: _ZERO_RESULT

    rep.full_load("Catalog_X", batch_size=1000)

    # старт — пробная страница (не batch_size), дальше деление на FULL_LOAD_BATCH_DIVISOR.
    assert [c["top"] for c in calls] == [20, 5, 1]
    assert all(c["skip"] == 0 for c in calls)


def test_full_load_remembers_reduced_page_size(db, monkeypatch):
    # Повторный прогон объекта начинает с уже подобранного размера, а не с пробной страницы.
    rep = _replicator(db)
    calls = []
    monkeypatch.setattr(DataReader, "read_object", _failing_above(4, calls))
    rep.writer.save = lambda name, obj, full_load_started_at=None: _ZERO_RESULT

    rep.full_load("Catalog_X", batch_size=1000)
    rep.full_load("Catalog_X", batch_size=1000)

    assert [c["top"] for c in calls] == [20, 5, 1, 1]


def test_next_page_size_follows_response_weight(db):
    # Размер следующей страницы считается из фактического веса выданной: сколько entry
    # укладывается в бюджет FULL_LOAD_TARGET_BYTES (32 МБ).
    rep = _replicator(db)

    # запись ~1 МБ (набор движений регистратора) → 32 записи на страницу
    assert rep._next_page_size("O", 20, 20, 20 * 1024 * 1024, 1000) == 32
    # килобайтные записи справочника → упираемся в batch_size как в верхнюю границу
    assert rep._next_page_size("O", 20, 20, 20 * 1024, 1000) == 1000
    # одна запись тяжелее всего бюджета → берём по одной, ниже уже нельзя
    assert rep._next_page_size("O", 20, 1, 64 * 1024 * 1024, 1000) == 1
    # подобранный размер запоминается на объект
    assert rep._full_load_page_size["O"] == 1
    # пустая страница/неизвестный вес — размер не трогаем
    assert rep._next_page_size("O", 7, 0, 0, 1000) == 7


def test_full_load_reraises_permanent_error(db, monkeypatch):
    # 400/403/404 уменьшением страницы не лечатся — пробрасываем сразу, без повторов.
    rep = _replicator(db)

    def fake_read_object(self, object_name, top=None, key_fields=None,
                         extra_filter=None, skip=None):
        raise requests.HTTPError("403", response=_response(403))

    monkeypatch.setattr(DataReader, "read_object", fake_read_object)
    rep.writer.save = lambda name, obj, full_load_started_at=None: _ZERO_RESULT

    with pytest.raises(requests.HTTPError):
        rep.full_load("Catalog_X", batch_size=1000)


def test_full_load_empty_object(db, monkeypatch):
    rep = _replicator(db)

    def fake_read_object(self, object_name, top=None, key_fields=None,
                         extra_filter=None, skip=None):
        self.clear()
        return 0     # объект пуст: первая же страница неполная → один запрос и останов

    monkeypatch.setattr(DataReader, "read_object", fake_read_object)
    saved = []
    def fake_save(name, obj, full_load_started_at=None):
        saved.append(name)
        return _ZERO_RESULT
    rep.writer.save = fake_save

    rep.full_load("Catalog_X", batch_size=2)
    assert saved == []   # сохранять нечего, но лог-строка с finished_at должна появиться
    with rep.engine.connect() as conn:
        rows = conn.execute(select(rep.onecdc_replicator_log.table.c.finished_at)).all()
    assert len(rows) == 1 and rows[0].finished_at is not None


def test_full_load_composite_key(db, monkeypatch):
    # Независимый регистр: ключ составной, сортировка идёт по всем его полям, страницы — $skip.
    rep = _replicator(db)
    meta = MetadataObject("InformationRegister_Indep", {"Period": "DateTime", "Dim_Key": "Guid"},
                          {"Period": "DateTime", "Dim_Key": "Guid"}, object_key=None)
    rep.metadata["InformationRegister_Indep"] = meta
    calls = []

    def fake_read_object(self, object_name, top=None, key_fields=None,
                         extra_filter=None, skip=None):
        calls.append({"key_fields": key_fields, "skip": skip})
        self.clear()
        if len(calls) == 1:      # одна полная страница, затем пустая → останов
            self[object_name] = DataObject(meta, [
                {"Period": datetime(2026, 1, 1), "Dim_Key": uuid.UUID(int=1)},
                {"Period": datetime(2026, 1, 2), "Dim_Key": uuid.UUID(int=2)}])
            return 2
        return 0

    monkeypatch.setattr(DataReader, "read_object", fake_read_object)
    # Границы периода тест не проверяет: объект мелкий, до нарезки дело не доходит
    # (см. Replicator._period_partitions).
    monkeypatch.setattr(DataReader, "read_date_bound", lambda *a, **k: None)
    rep.writer.save = lambda name, obj, full_load_started_at=None: _ZERO_RESULT

    rep.full_load("InformationRegister_Indep", batch_size=2)

    assert calls[0]["key_fields"] == ["Period", "Dim_Key"]
    assert [c["skip"] for c in calls] == [0, 2]


def test_read_object_page_url(db, monkeypatch):
    # Формирование URL страницы: $top, $skip, $orderby.
    md = MetadataReader("http://x")
    reader = DataReader("http://x", md)
    captured = {}

    class _Resp(FakeResponseMixin):
        ok = True
        text = '<feed xmlns="http://www.w3.org/2005/Atom"></feed>'
        content = text.encode()

    def fake_get(url, **kwargs):
        captured["url"] = url
        return _Resp()

    monkeypatch.setattr("onecdc.data_reader.requests.get", fake_get)

    # Смещение в URL; без фильтра $filter не появляется.
    reader.read_object("Catalog_X", top=500, key_fields=["Ref_Key"], skip=1000)
    url = captured["url"]
    assert "$top=500" in url and "$skip=1000" in url and "$orderby=Ref_Key" in url
    assert "$filter=" not in url
    # skip=0 (первая страница) в URL не пишем — 1С и так отдаёт выборку с начала.
    reader.read_object("Catalog_X", top=500, key_fields=["Ref_Key"], skip=0)
    assert "$skip" not in captured["url"]

    # Регистр: сортировка по регистратору — одна entry = набор записей, страница не рвёт набор.
    reader.read_object("AccumulationRegister_R", top=100, key_fields=["Recorder"], skip=100)
    assert "$orderby=Recorder" in captured["url"]

    # Составной ключ независимого регистра: $orderby по всем его полям.
    reader.read_object("InformationRegister_Indep", top=100,
                       key_fields=["Period", "Dim_Key"], skip=100)
    assert "$orderby=Period,Dim_Key" in captured["url"]


class _SyncExecutor:
    """Синхронный «пул»: submit выполняет задачу сразу (детерминированно, без потоков)."""
    def submit(self, fn, *args):
        fn(*args)


class _RecordingExecutor:
    """Записывает сабмиты, не выполняя их."""
    def __init__(self):
        self.submitted = []
    def submit(self, fn, *args):
        self.submitted.append(args)


def _flag_row(rep, name):
    t = rep.metadata.objects_table
    with rep.engine.connect() as c:
        return c.execute(select(t).where(t.c.object_full_name == name)).one()


def test_dispatch_runs_full_load_and_marks_loaded(db):
    rep = _replicator(db)
    rep.metadata._sync_objects(["Catalog_X"])          # первая sync создаёт таблицу-реестр
    rep.metadata.require_full_load_if_new("Catalog_X")  # объект пришёл в пакете, не выгружался → нужно

    loaded = []
    rep._load_object = lambda name, **kw: loaded.append(name) or 0
    rep._dispatch_full_loads(_SyncExecutor())

    assert loaded == ["Catalog_X"]                      # выгрузка запущена
    row = _flag_row(rep, "Catalog_X")
    assert row.full_load_is_required in (False, 0)       # mark_full_loaded снял требование
    assert row.last_full_load_dt is not None             # и проставил дату
    assert row.full_load_requested_at is None
    with rep._full_load_claim.hold("Catalog_X") as claimed:
        assert claimed                                  # захват снят — объект снова свободен


def test_manual_flag_without_timestamp_is_processed(db, caplog):
    caplog.set_level('INFO', logger='onecdc.replicator')
    with _replicator(db) as rep:
        name = 'Catalog_X'
        rep.metadata._sync_objects([name])
        table = rep.metadata.objects_table
        with db.engine.begin() as conn:
            conn.execute(update(table).where(table.c.object_full_name == name)
                         .values(full_load_is_required=True))
        assert _flag_row(rep, name).full_load_requested_at is None

        loaded = []
        rep._load_object = lambda name, **kw: loaded.append(name) or 0
        rep._dispatch_full_loads(_SyncExecutor())

        assert loaded == [name]
        row = _flag_row(rep, name)
        assert not row.full_load_is_required and row.last_full_load_dt is not None
        assert 'started: source=queue, reason=pending request; reason not specified' in caplog.text
        assert row.last_full_load_reason == 'pending request; reason not specified'


@pytest.mark.parametrize('scheduled', [False, True], ids=['background', 'initial-cron'])
@pytest.mark.parametrize('automatic', [False, True], ids=['disabled', 'enabled'])
def test_new_field_during_full_load(db, monkeypatch, caplog, scheduled, automatic):
    caplog.set_level('INFO', logger='onecdc.replicator')
    with _replicator(db) as rep:
        rep._automatic_full_load = automatic
        name = 'Catalog_X'
        old = rep.metadata[name]
        key = {'Ref_Key': 'Guid'}
        new = MetadataObject(name, dict(key, Date='DateTime', Extra='String'), key)
        rep.metadata[name] = new
        rep.metadata._sync_objects([name])
        row_data = dict(Ref_Key=uuid.UUID(int=1), is_deleted_or_empty=False,
                        exchange_message_no=0)
        rep.writer.save(name, DataObject(old, [row_data.copy()]))
        # Первая запись всей истории покрывает поле без второго прогона.
        rep.metadata.require_full_load(name)
        original_order = _flag_row(rep, name).full_load_requested_at
        assert original_order is not None
        reads = []

        def read_page(self, object_name, **kwargs):
            with _replicator(db) as other:
                other.metadata.objects_table = rep.metadata.objects_table
                with pytest.raises(FullLoadBusy):
                    other.full_load(object_name, skip_if_busy=False)
            reads.append(object_name)
            self.clear()
            self[object_name] = DataObject(new, [dict(row_data, Extra='new')])
            return 1

        monkeypatch.setattr(DataReader, 'read_object', read_page)
        if scheduled:
            FullLoadCron(rep, name, cron='0 3 * * *', date_field='Date',
                         date_from=timedelta(days=3)).run_once()
        else:
            rep._dispatch_full_loads(_SyncExecutor())

        assert reads == [name]
        row = _flag_row(rep, name)
        assert row.last_full_load_dt is not None
        assert not row.full_load_is_required and row.full_load_requested_at is None
        assert 'covers new columns in Catalog_X: Extra' in caplog.text
        rep._dispatch_full_loads(_SyncExecutor())
        assert reads == [name]


@pytest.mark.parametrize('bounds', [dict(date_from=date(2026, 1, 1)), dict(date_to=date(2026, 2, 1)),
                                    dict(date_from=date(2026, 1, 1), date_to=date(2026, 2, 1)), {}])
def test_new_column_in_partial_or_later_page(db, monkeypatch, bounds):
    with _replicator(db) as rep:
        name = 'Catalog_X'
        key = {'Ref_Key': 'Guid'}
        old = rep.metadata[name]
        meta = MetadataObject(name, dict(key, Date='DateTime', Extra='String'), key)
        rep.metadata[name] = meta
        rep.metadata._sync_objects([name])
        row = dict(Ref_Key=uuid.UUID(int=1), is_deleted_or_empty=False, exchange_message_no=0)
        rep.writer.save(name, DataObject(old, [row.copy()]))

        def read(self, object_name, skip, **kwargs):
            self.clear()
            if skip >= (1 if bounds else 2):
                return 0
            values = dict(row, Ref_Key=uuid.UUID(int=skip + 1))
            if bounds or skip:
                values['Extra'] = 'new'
            # Позднее поле появляется и в метаданных только на второй странице.
            self[name] = DataObject(meta if bounds or skip else old, [values])
            return 1

        monkeypatch.setattr(DataReader, 'read_object', read)
        rep.full_load(name, batch_size=1, date_field='Date', mark_missing=False, **bounds)
        result = _flag_row(rep, name)
        assert result.full_load_is_required
        assert 'Extra' in result.full_load_request_reason
        assert ('date-limited' in result.full_load_request_reason) == bool(bounds)


def test_queue_reason_visible_at_start_after_upgrade(db, monkeypatch, caplog):
    from sqlalchemy import text
    name = 'Catalog_X'
    with _replicator(db) as first:
        first.metadata._sync_objects([name])
        first.metadata.require_full_load(name, reason='new column Вес')
        with db.engine.begin() as conn:
            conn.execute(text(f'ALTER TABLE "{db.schema}".onecdc_replicator_log '
                              'DROP COLUMN full_load_reason, DROP COLUMN full_load_source'))
    with _replicator(db) as rep:
        rep.metadata._sync_objects([name])
        caplog.set_level('INFO', logger='onecdc.replicator')
        log = rep.onecdc_replicator_log.table
        observed = []

        def read(*args, **kwargs):
            assert 'started: source=queue, reason=new column Вес' in caplog.text
            with db.engine.connect() as conn:
                row = conn.execute(select(log)).one()
            observed.append((row.full_load_source, row.full_load_reason, row.status))
            rep.metadata.require_full_load(name, reason='second request')
            return 0

        monkeypatch.setattr(DataReader, 'read_object', read)
        rep._run_full_load(name)
        assert observed == [('queue', 'new column Вес', 'running')]
        row = _flag_row(rep, name)
        assert row.last_full_load_reason == 'new column Вес'
        assert row.full_load_request_reason == 'second request'
        with db.engine.connect() as conn:
            assert conn.scalar(select(log.c.status)) == 'completed'


@pytest.mark.parametrize('outcome', ['success', 'failure', 'new_order'])
def test_direct_full_load_first_page_recovery(db, monkeypatch, outcome):
    name = 'Catalog_X'
    with _replicator(db) as rep:
        key = {'Ref_Key': 'Guid'}
        old = rep.metadata[name]
        meta = MetadataObject(name, dict(key, Date='DateTime', Extra='String'), key)
        rep.metadata[name] = meta
        rep.metadata._sync_objects([name])
        row = dict(Ref_Key=uuid.UUID(int=1), is_deleted_or_empty=False, exchange_message_no=0)
        rep.writer.save(name, DataObject(old, [row.copy()]))

        def read(self, object_name, skip, **kwargs):
            self.clear()
            if not skip:
                self[name] = DataObject(meta, [dict(row, Extra='new')])
                return 1
            assert _flag_row(rep, name).full_load_is_required
            if outcome == 'failure':
                raise RuntimeError('page two')
            if outcome == 'new_order':
                rep.metadata.require_full_load(name, reason='independent order')
            return 0

        monkeypatch.setattr(DataReader, 'read_object', read)
        if outcome == 'failure':
            with pytest.raises(RuntimeError, match='page two'):
                rep.full_load(name, batch_size=1, mark_missing=False)
        else:
            rep.full_load(name, batch_size=1, mark_missing=False)
        state = _flag_row(rep, name)
        assert (state.last_full_load_dt is None) == (outcome == 'failure')
        assert state.full_load_is_required == (outcome != 'success')
        if outcome == 'new_order':
            assert 'independent order' in state.full_load_request_reason


@pytest.mark.parametrize('bounds', [{}, {'date_from': '2025-01-01'}, {'date_to': '2025-01-31'},
                                    {'date_from': '2025-01-01', 'date_to': '2025-01-31'}])
def test_direct_completion_depends_on_date_bounds(db, monkeypatch, bounds):
    with _replicator(db) as rep:
        name = 'Catalog_X'
        rep.metadata._sync_objects([name])
        rep.metadata.require_full_load(name, reason='old order')
        monkeypatch.setattr(rep, '_load_object', lambda *args, **kwargs: 7)
        rep.full_load(name, date_field='Date', **bounds)
        row = _flag_row(rep, name)
        assert row.full_load_is_required == bool(bounds)
        assert (row.last_full_load_dt is None) == bool(bounds)
        assert row.last_full_load_rows_modified == (None if bounds else 7)


def test_completion_rolls_back_when_log_cannot_finish(db, monkeypatch, caplog):
    with _replicator(db) as rep:
        name = 'Catalog_X'
        rep.metadata._sync_objects([name])
        rep.metadata.require_full_load(name, reason='old order')
        caplog.set_level('INFO')
        monkeypatch.setattr(rep, '_load_object', lambda *args, **kw: 7)

        def fail(*args, **kw):
            raise RuntimeError('secret error detail')

        log = rep.onecdc_replicator_log
        monkeypatch.setattr(log, 'write_result', fail)
        with pytest.raises(RuntimeError, match='secret error detail'):
            rep.full_load(name, reason='manual reconciliation')
        row = _flag_row(rep, name)
        assert row.last_full_load_dt is None and row.full_load_request_reason == 'old order'
        assert 'started: source=direct, reason=manual reconciliation' in caplog.text
        assert 'Full load of Catalog_X finished' not in caplog.text
        with db.engine.connect() as conn:
            event = conn.execute(select(log.table)).one()
        assert event.status == 'failed' and event.error_message == 'RuntimeError'
        assert event.finished_at is None


def test_stale_queue_job_does_not_log_start(db, monkeypatch, caplog):
    with _replicator(db) as rep:
        rep.metadata._sync_objects(['Catalog_X'])
        caplog.set_level('INFO')
        monkeypatch.setattr(rep, '_load_object', lambda *a, **kw: pytest.fail('stale job'))
        rep._run_full_load('Catalog_X')
        assert 'Full load of Catalog_X started' not in caplog.text
        with db.engine.connect() as conn:
            assert not conn.execute(select(rep.onecdc_replicator_log.table)).first()


@pytest.mark.parametrize('stop', [False, True], ids=['failure', 'stop'])
def test_interrupted_full_load_keeps_request_and_does_not_record_completion(db, monkeypatch, stop):
    with _replicator(db) as rep:
        name = 'Catalog_X'
        rep.metadata._sync_objects([name])
        rep.metadata.require_full_load(name)
        previous = _flag_row(rep, name)
        rep._stop_signal = StopSignal()

        def interrupted(*args, **kwargs):
            if stop:
                rep.request_stop()
                return 0
            raise RuntimeError('1С недоступна')

        monkeypatch.setattr(rep, '_load_object', interrupted)
        rep._run_full_load(name)
        assert _flag_row(rep, name) == previous


def test_a_claimed_object_is_declined_by_the_worker_not_by_dispatch(db, monkeypatch):
    """
    Объект, который выгружает кто-то другой, отсеивается в момент старта выгрузки, а не при
    постановке в очередь.

    Раньше захват брался при постановке, и при двух воркерах десяток объектов ждал очереди с
    активным захватом: для расписаний в других процессах они всё это время были заняты, хотя никто
    их не читал. Теперь очередь никого не блокирует, а лишний сабмит стоит одного UPDATE.

    Отказ приходит из самого full_load (он же и занимает объект), поэтому подменяется чтение под
    ним: заглушка поверх full_load спрятала бы проверяемое.
    """
    rep, other = _replicator(db), _replicator(db)
    rep.metadata._sync_objects(["Catalog_X"])
    other.metadata._sync_objects(["Catalog_X"])
    rep.metadata.require_full_load_if_new("Catalog_X")
    with other.claim_full_load("Catalog_X") as claimed:
        assert claimed
        ex = _RecordingExecutor()
        rep._dispatch_full_loads(ex)
        assert ex.submitted == [("Catalog_X",)], 'очередь не должна ходить в БД за захватом'

        loaded = []
        monkeypatch.setattr(Replicator, "_load_object",
                            lambda self, name, **kw: loaded.append(name) or 0)
        rep._run_full_load("Catalog_X")

        assert loaded == [], 'воркер взялся за объект, который держит другой процесс'
        assert "Catalog_X" not in rep._full_load_queued, 'объект застрял в очереди навсегда'
        # И заказ остался: отметить объект выгруженным, не выгрузив его, значит больше к нему
        # не вернуться.
        assert _flag_row(rep, "Catalog_X").full_load_is_required in (True, 1)


def test_the_same_object_is_not_queued_twice(db):
    # От повторной постановки защищает множество «уже в очереди» — ровно для этого раньше служил
    # ранний захват.
    rep = _replicator(db)
    rep.metadata._sync_objects(["Catalog_X"])
    rep.metadata.require_full_load_if_new("Catalog_X")

    ex = _RecordingExecutor()
    rep._dispatch_full_loads(ex)
    rep._dispatch_full_loads(ex)

    assert ex.submitted == [("Catalog_X",)]


def test_a_failed_full_load_backs_off_instead_of_retrying_every_cycle(db, monkeypatch):
    """
    После ошибки пауза перед повторной выгрузкой должна увеличиваться. Без неё каждая попытка
    начинала чтение объекта заново через interval секунд. При устойчивой ошибке это создавало
    постоянную нагрузку на 1С, не позволяя завершить выгрузку.
    """
    from onecdc.replicator import FULL_LOAD_MAX_BACKOFF, FULL_LOAD_RETRY_DELAY

    rep = _replicator(db)
    rep.metadata._sync_objects(["Catalog_X"])
    rep.metadata.require_full_load_if_new("Catalog_X")

    def boom(self, name, **kwargs):
        raise RuntimeError('1С недоступна')

    monkeypatch.setattr(Replicator, "full_load", boom)
    ex = _RecordingExecutor()

    rep._dispatch_full_loads(ex)
    rep._run_full_load("Catalog_X")
    assert rep._full_load_delay["Catalog_X"] == FULL_LOAD_RETRY_DELAY * 2

    # Следующий цикл объект не берёт: пауза ещё не вышла.
    ex.submitted.clear()
    rep._dispatch_full_loads(ex)
    assert ex.submitted == [], 'упавший объект берут заново той же минутой'

    # Пауза растёт, но не выше потолка.
    for _ in range(20):
        rep._full_load_retry_at["Catalog_X"] = 0
        rep._dispatch_full_loads(ex)
        rep._run_full_load("Catalog_X")
    assert rep._full_load_delay["Catalog_X"] == FULL_LOAD_MAX_BACKOFF

    # Удачная выгрузка паузу снимает.
    monkeypatch.setattr(Replicator, "full_load", lambda self, name, **kw: 0)
    rep._full_load_retry_at["Catalog_X"] = 0
    rep._dispatch_full_loads(ex)
    rep._run_full_load("Catalog_X")
    assert "Catalog_X" not in rep._full_load_retry_at


def test_build_date_filter(db):
    rep = _replicator(db)
    rep.metadata["Document_Y"] = MetadataObject(
        "Document_Y", {"Ref_Key": "Guid", "Date": "DateTime"}, {"Ref_Key": "Guid"})

    assert rep._build_date_filter("Document_Y", None, None, None) is None
    # нижняя граница — с начала дня (ge полночь)
    assert rep._build_date_filter("Document_Y", "Period", date(2026, 6, 1), None) \
        == "Period ge datetime'2026-06-01T00:00:00'"
    # верхняя граница — чистая дата → весь день целиком (lt полночь следующего дня)
    assert rep._build_date_filter("Document_Y", "Date", date(2026, 6, 1), date(2026, 6, 30)) \
        == "Date ge datetime'2026-06-01T00:00:00' and Date lt datetime'2026-07-01T00:00:00'"
    # верхняя граница — дата-время → как есть (le)
    assert rep._build_date_filter("Document_Y", "Date", None, datetime(2026, 6, 30, 15, 0, 0)) \
        == "Date le datetime'2026-06-30T15:00:00'"
    with pytest.raises(ValueError, match="date_field"):
        rep._build_date_filter("Document_Y", None, date(2026, 6, 1), None)


def test_full_load_accepts_db_names(db, monkeypatch):
    """
    Имя объекта и имя поля даты принимаются в обеих формах: как в 1С (`Catalog_Номенклатура`,
    `Дата`) и как в БД (`Catalog_Nomenklatura`, `Data`). Настраивая выгрузку, смотрят в базу и в
    реестр onecdc_metadata_objects, а не в конфигуратор, и то же имя таблицы стоит у обработчиков
    в `ON` — API не должен требовать переключаться между двумя словарями.
    """
    rep = _replicator(db)
    rep.metadata["Catalog_Номенклатура"] = MetadataObject(
        "Catalog_Номенклатура", {"Ref_Key": "Guid", "Дата": "DateTime"},
        {"Ref_Key": "Guid"}, object_key=None)
    captured = {}

    def fake_read_object(self, object_name, top=None, key_fields=None,
                         extra_filter=None, skip=None):
        captured["object_name"] = object_name
        captured["extra_filter"] = extra_filter
        self.clear()
        return 0

    monkeypatch.setattr(DataReader, "read_object", fake_read_object)
    monkeypatch.setattr(DataReader, "read_date_bound", lambda *a, **k: None)
    rep.writer.save = lambda name, obj, full_load_started_at=None: _ZERO_RESULT

    # Имя таблицы и имя колонки — в 1С уходят имена 1С.
    rep.full_load("Catalog_Nomenklatura", date_field="Data", date_from=date(2026, 6, 1))
    assert captured["object_name"] == "Catalog_Номенклатура"
    assert captured["extra_filter"] == "Дата ge datetime'2026-06-01T00:00:00'"

    # Формы можно смешивать.
    rep.full_load("Catalog_Nomenklatura", date_field="Дата", date_from=date(2026, 6, 1))
    assert captured["object_name"] == "Catalog_Номенклатура"

    # Один и тот же объект, названный по-разному, занимает одну позицию: иначе claim пропустил бы
    # вторую выгрузку того же объекта (см. Replicator.claim_full_load). Захват живёт в реестре,
    # поэтому реестр для этой проверки нужен настоящий.
    rep.metadata._sync_objects(["Catalog_Номенклатура"])
    with rep.claim_full_load("Catalog_Nomenklatura") as first:
        with rep.claim_full_load("Catalog_Номенклатура") as second:
            assert first and not second


def test_unknown_name_names_both_forms(db):
    # Раньше имя в форме БД доезжало до середины прогона и падало «no primary key» — по такому
    # сообщению догадаться, что дело в форме имени, было невозможно.
    rep = _replicator(db)
    with pytest.raises(ValueError, match="expected a 1C name .* or a table name"):
        rep.full_load("Catalog_NetTakogo")
    with pytest.raises(ValueError, match="expected a 1C name .* or a column name"):
        rep.full_load("Catalog_X", date_field="NetTakogo", date_from=date(2026, 6, 1))


def test_odata_datetime_pads_the_year():
    """
    Год в литерале datetime обязан быть четырёхзначным. `strftime('%Y')` его НЕ дополняет
    (на этой платформе datetime(1,1,1) даёт '1-01-01'), а 1С такой литерал отвергает — проверено
    на реальной 1С: `datetime'1-01-01T00:00:00'` → 400 «Ошибка при разборе опции запроса $filter»,
    `datetime'0001-01-01T00:00:00'` → 200.

    Это не экзотика: 0001-01-01 — пустая дата 1С, она лежит в обычных данных (измерение-дата
    независимого регистра сведений), и литералы строятся в том числе из прочитанных значений —
    курсор по периоду и перепроверка кандидатов на пометку. Из-за этого `mark_missing` падал на
    любом регистре с пустой датой в ключе.
    """
    from onecdc.data_reader import _odata_literal

    assert Replicator._odata_datetime(date(1, 1, 1)) == "datetime'0001-01-01T00:00:00'"
    assert Replicator._odata_datetime(datetime(209, 1, 1)) == "datetime'0209-01-01T00:00:00'"
    assert _odata_literal(datetime(1, 1, 1), 'DateTime') == "datetime'0001-01-01T00:00:00'"
    # Обычная дата-время не пострадала, доли секунды усекаются.
    assert _odata_literal(datetime(2026, 4, 22, 13, 5, 9, 7777), 'DateTime') \
        == "datetime'2026-04-22T13:05:09'"


def test_odata_datetime_completes_iso_string_bound():
    """
    Граница периода строкой — задокументированная форма (README_API: «дата, дата-время,
    ISO-строка»), и в расписании её естественно написать коротко: date_from='2026-09-01'.
    Раньше строка подставлялась в литерал как есть, а 1С требует полный литерал со временем и
    отвечает 400 «Ошибка при разборе опции запроса $filter» — проверено на реальной 1С:
    datetime'2026-09-01' → 400, datetime'2026-09-01T00:00:00' → 200. Поэтому ISO-строка
    разбирается и форматируется тем же способом, что date и datetime.
    """
    assert Replicator._odata_datetime('2026-09-01') == "datetime'2026-09-01T00:00:00'"
    assert Replicator._odata_datetime('2026-09-01T13:05:09') == "datetime'2026-09-01T13:05:09'"
    assert Replicator._odata_datetime('2026-09-01 13:05:09') == "datetime'2026-09-01T13:05:09'"
    # Строка, которую разобрать не удалось (в том числе год без ведущих нулей — такой ISO
    # fromisoformat не принимает), идёт в запрос как есть: свой литерал пользователь мог
    # подставить осознанно, а неверный 1С отвергнет сама и скажет чем именно.
    assert Replicator._odata_datetime('1-01-01T00:00:00') == "datetime'1-01-01T00:00:00'"
    assert Replicator._odata_datetime('не дата') == "datetime'не дата'"


def test_build_date_filter_wraps_record_set_register(db):
    """
    У регистра, подчинённого регистратору, entry — это набор записей, и поля Period на верхнем
    уровне нет: оно лежит внутри вложенной коллекции RecordSet. Плоское `Period ge ...` живая 1С
    отвергает с 400 «Сегмент пути Period не найден!», поэтому фильтр обязан быть лямбдой по
    коллекции.
    """
    rep = _replicator(db)
    rep.metadata["AccumulationRegister_R"] = MetadataObject(
        "AccumulationRegister_R", {"Recorder": "Guid", "Period": "DateTime"},
        {"Recorder": "Guid", "Recorder_Type": "String"},
        object_key=["Recorder", "Recorder_Type"])

    assert rep._is_record_set_object("AccumulationRegister_R")
    assert rep._build_date_filter("AccumulationRegister_R", "Period",
                                  date(2026, 6, 1), date(2026, 6, 30)) == (
        "RecordSet/any(r: r/Period ge datetime'2026-06-01T00:00:00' and "
        "r/Period lt datetime'2026-07-01T00:00:00')")

    # Табличная часть тоже имеет object_key (Ref_Key), но читается плоскими строками — её
    # оборачивать нельзя.
    rep.metadata["Document_Y_Tovary"] = MetadataObject(
        "Document_Y_Tovary", {"Ref_Key": "Guid", "Date": "DateTime"},
        {"Ref_Key": "Guid", "LineNumber": "Int64"}, object_key=["Ref_Key"], is_table_part=True)
    assert not rep._is_record_set_object("Document_Y_Tovary")
    assert rep._build_date_filter("Document_Y_Tovary", "Date", date(2026, 6, 1), None) \
        == "Date ge datetime'2026-06-01T00:00:00'"

    # Независимый регистр сведений читается плоскими записями (регистратора у него нет,
    # object_key пуст), и дата-измерение лежит на верхнем уровне — лямбда ему не нужна и не
    # подходит. Имя поля при этом произвольное: у документа это Date, у регистра с регистратором
    # Period, а у независимого — как назвал разработчик конфигурации.
    rep.metadata["InformationRegister_P"] = MetadataObject(
        "InformationRegister_P", {"Номенклатура_Key": "Guid", "Дата": "DateTime"},
        {"Номенклатура_Key": "Guid", "Дата": "DateTime"}, object_key=None)
    assert not rep._is_record_set_object("InformationRegister_P")
    assert rep._build_date_filter("InformationRegister_P", "Дата",
                                  date(2026, 6, 1), date(2026, 6, 30)) == (
        "Дата ge datetime'2026-06-01T00:00:00' and Дата lt datetime'2026-07-01T00:00:00'")


def test_full_load_passes_date_filter(db, monkeypatch):
    # full_load транслирует date_field/date_from/date_to в extra_filter и отдаёт его в read_object.
    rep = _replicator(db)
    captured = {}

    def fake_read_object(self, object_name, top=None, key_fields=None,
                         extra_filter=None, skip=None):
        captured["extra_filter"] = extra_filter
        self.clear()
        return 0

    monkeypatch.setattr(DataReader, "read_object", fake_read_object)
    # Границы периода тест не проверяет: объект мелкий, до нарезки дело не доходит
    # (см. Replicator._period_partitions).
    monkeypatch.setattr(DataReader, "read_date_bound", lambda *a, **k: None)
    rep.writer.save = lambda name, obj, full_load_started_at=None: _ZERO_RESULT

    rep.full_load("Catalog_X", batch_size=2, date_field="Date",
                  date_from=date(2026, 6, 1), date_to=date(2026, 6, 30))
    # date_to — чистая дата → верхняя граница lt полночь следующего дня (весь 30-е включён).
    assert captured["extra_filter"] == \
        "Date ge datetime'2026-06-01T00:00:00' and Date lt datetime'2026-07-01T00:00:00'"


def test_read_object_extra_filter(db, monkeypatch):
    # extra_filter уходит в $filter как есть: пробелы кодируются, двоеточия datetime сохраняются.
    md = MetadataReader("http://x")
    reader = DataReader("http://x", md)
    captured = {}

    class _Resp(FakeResponseMixin):
        ok = True
        text = '<feed xmlns="http://www.w3.org/2005/Atom"></feed>'
        content = text.encode()

    monkeypatch.setattr("onecdc.data_reader.requests.get",
                        lambda url, **kw: captured.__setitem__("url", url) or _Resp())

    reader.read_object("Document_X", top=100, key_fields=["Ref_Key"], skip=100,
                       extra_filter="Date ge datetime'2026-06-01T00:00:00' "
                                    "and Date lt datetime'2026-07-01T00:00:00'")
    url = captured["url"]
    assert "$filter=Date%20ge%20datetime'2026-06-01T00:00:00'" in url  # ':' оставлены как есть
    assert "%20and%20Date%20lt%20datetime'2026-07-01T00:00:00'" in url


def test_page_timestamp_is_clamped_to_unfinished_merges(db, monkeypatch):
    """
    Отметка страницы прижимается к незавершённым merge — той же границей, что и окно обработчика.

    merged_on штампуется внутри merge-транзакции, а коммитится позже. Чужой merge, начавшийся до
    нашего чтения и закоммиченный после, оставил бы merged_on левее «сейчас»: guard счёл бы строку
    старой, и снимок затёр бы свежее изменение. Поэтому точка отсчёта — не «сейчас», а старт самого
    раннего живого незавершённого merge по таблицам этого объекта.
    """
    rep = _replicator(db)
    meta = rep.metadata["Catalog_X"]

    def fake_read_object(self, object_name, top=None, key_fields=None,
                         extra_filter=None, skip=None):
        self.clear()
        self[object_name] = DataObject(meta, [{"Ref_Key": uuid.UUID(int=1)}])
        return 1

    monkeypatch.setattr(DataReader, "read_object", fake_read_object)

    saved = []
    rep.writer.save = lambda name, obj, full_load_started_at=None: (
        saved.append(full_load_started_at) or _ZERO_RESULT)

    # Чужой merge в ту же таблицу, ещё не закоммиченный: его строки другим процессам не видны.
    from dbmerge import MergeTracker

    with rep, MergeTracker(db.engine, schema=db.schema) as other_tracker:
        record, _ = other_tracker.exec(
            lambda: rep.full_load("Catalog_X", batch_size=10),
            destination=(db.schema, "Catalog_X"))

    assert saved == [record.started_at]


def _partitioned(db, monkeypatch, rows_per_page, *, date_field="Date"):
    """
    Репликатор с объектом, у которого есть дата, и подменённым чтением. Возвращает (rep, calls),
    где calls — список $filter каждой прочитанной страницы: по ним и видно нарезку.
    """
    rep = _replicator(db)
    meta = MetadataObject("Document_Y", {"Ref_Key": "Guid", date_field: "DateTime"},
                          {"Ref_Key": "Guid"}, object_key=None)
    rep.metadata["Document_Y"] = meta
    calls = []
    counter = {"v": 0}

    def fake_read_object(self, object_name, top=None, key_fields=None,
                         extra_filter=None, skip=None):
        calls.append(extra_filter)
        n = rows_per_page(extra_filter, skip or 0)
        keys = []
        for _ in range(n):
            counter["v"] += 1
            keys.append(uuid.UUID(int=counter["v"]))
        self.clear()
        self[object_name] = DataObject(meta, [{"Ref_Key": k} for k in keys])
        return n

    monkeypatch.setattr(DataReader, "read_object", fake_read_object)
    monkeypatch.setattr(DataReader, "read_date_bound",
                        lambda self, name, field, *, newest, extra_filter=None:
                        datetime(2026, 3, 20) if newest else datetime(2026, 1, 15))
    rep.writer.save = lambda name, obj, full_load_started_at=None: _ZERO_RESULT
    return rep, calls


def test_deep_object_is_read_by_day_windows_newest_first(db, monkeypatch):
    """
    Объект, который не дочитался за FULL_LOAD_PARTITION_MAX_PAGES страниц, перечитывается окнами
    по периоду — от свежих к старым.

    Смысл в $skip: без окон 1С на каждую страницу строит выборку заново, сортирует её целиком и
    отбрасывает первые N строк, поэтому цена растёт квадратично. Фильтр по периоду переводит
    запрос на индекс (Дата у документа входит в него), и сортируется маленький кусок. Порядок от
    свежих к старым выбран потому, что свежие данные нужнее: при обрыве прогона они уже в БД.

    Окна отмеряются В днях, а не календарными месяцами, и стыкуются встык по полному datetime —
    время в границах не отбрасывается, иначе между окнами появилась бы дыра.
    """
    # Без фильтра страницы всегда полные (объект «бездонный»), с фильтром — одна строка.
    rep, calls = _partitioned(db, monkeypatch, lambda flt, skip: 1 if flt else 10)
    rep.full_load("Document_Y", batch_size=10)

    first_pass = [c for c in calls if c is None]
    assert len(first_pass) == FULL_LOAD_PARTITION_MAX_PAGES, \
        'сначала объект читается как есть и обрывается на лимите страниц'

    windows = [c for c in calls if c]
    # Границы известны (2026-01-15 .. 2026-03-20), поэтому обход начинается от самой поздней даты,
    # а не от «сейчас»: пустой промежуток до сегодняшнего дня окнами не перебирается.
    assert windows[0] == "Date ge datetime'2026-03-20T00:00:00'", \
        'первое окно открыто вверх: дата в будущем и строки, созданные во время прогона'

    # Дальше вниз шагами по FULL_LOAD_WINDOW_DAYS, встык.
    assert windows[1] == ("Date ge datetime'2026-02-18T00:00:00' and "
                          "Date lt datetime'2026-03-20T00:00:00'")
    assert windows[2] == ("Date ge datetime'2026-01-19T00:00:00' and "
                          "Date lt datetime'2026-02-18T00:00:00'")
    # Окно, накрывшее самую раннюю дату, — последнее: ниже ничего нет.
    assert windows[3] == ("Date ge datetime'2025-12-20T00:00:00' and "
                          "Date lt datetime'2026-01-19T00:00:00'")
    assert len(windows) == 4, 'ниже самой ранней даты окон быть не должно'

    # Окна стыкуются встык: правая граница каждого равна левой предыдущего — дыр нет.
    starts = [c.split("ge datetime'")[1][:19] for c in windows]
    ends = [c.split("lt datetime'")[1][:19] for c in windows[1:]]
    assert ends == starts[:-1]


def test_absurd_oldest_date_does_not_walk_the_calendar(db, monkeypatch):
    """
    Нижняя граница, полученная от 1С, не годится как мера работы: в периоде регистра сведений
    встречается мусор — пустая дата 1С (0001-01-01) или промах пальцем (в демо-базе бухгалтерии
    лежит запись за 0209 год). Шагая окнами до неё, обход дал бы 22 тысячи запросов, внешне
    неотличимых от зависшего прогона.

    Поэтому пустые окна считаются всегда, а не только когда границу спросить не у кого: три
    подряд — и остаток истории добирается одним сплошным чтением. Обход ограничен плотностью
    данных, а не календарём.
    """
    # Данные есть только в самом свежем окне; всё, что ниже, пусто — как у регистра с одной
    # древней записью.
    rep, calls = _partitioned(db, monkeypatch,
                              lambda flt, skip: 10 if flt is None else (1 if 'lt' not in flt else 0))
    monkeypatch.setattr(DataReader, "read_date_bound",
                        lambda self, name, field, *, newest, extra_filter=None:
                        datetime(2026, 3, 20) if newest else datetime(209, 1, 1))

    rep.full_load("Document_Y", batch_size=10)

    windows = [c for c in calls if c]
    assert len(windows) == 2 + FULL_LOAD_EMPTY_WINDOWS_TO_STOP, (
        f'окон должно быть ровно {2 + FULL_LOAD_EMPTY_WINDOWS_TO_STOP}: открытое вверх, '
        f'{FULL_LOAD_EMPTY_WINDOWS_TO_STOP} пустых и хвост — а не тысячи до 209 года')
    assert windows[0] == "Date ge datetime'2026-03-20T00:00:00'"
    # Хвост открыт вниз: одним чтением забирает всё, включая древнюю запись.
    assert windows[-1].startswith("Date lt datetime'") and ' ge ' not in windows[-1]


def test_small_object_is_not_windowed(db, monkeypatch):
    """
    Мелкому объекту окна только вредят: он укладывается в пару страниц, а обход стоил бы запроса
    на каждое окно истории, даже пустое. Проверено на живой базе: 74 запроса против 2.
    """
    rep, calls = _partitioned(db, monkeypatch, lambda flt, skip: 1)
    rep.full_load("Document_Y", batch_size=10)

    assert calls == [None], 'объект дочитан с первого захода — окон быть не должно'


def test_deep_window_is_narrowed(db, monkeypatch):
    """
    Окно, которое само по себе даёт глубокий $skip, сужается и перечитывается с того же места —
    иначе обход окнами не спасает. Только сужение: обратно окно не растёт, иначе мы снова упёрлись
    бы в лимит и заплатили за перечитывание ещё раз.
    """
    deep = ("Date ge datetime'2026-02-18T00:00:00' and "
            "Date lt datetime'2026-03-20T00:00:00'")

    def rows(flt, skip):
        # Бездонны объект целиком и первое окно вниз; всё остальное — по одной странице.
        return 10 if flt is None or flt == deep else 1

    rep, calls = _partitioned(db, monkeypatch, rows)
    rep.full_load("Document_Y", batch_size=10)

    assert len([c for c in calls if c == deep]) == FULL_LOAD_PARTITION_MAX_PAGES, \
        'глубокое окно должно оборваться на лимите страниц, а не читаться до конца'

    windows = [c for c in calls if c]
    # 30 дней не поддались → 10 дней (30 // FULL_LOAD_WINDOW_DIVISOR), тот же правый край.
    assert ("Date ge datetime'2026-03-10T00:00:00' and "
            "Date lt datetime'2026-03-20T00:00:00'") in windows, \
        'окно обязано сузиться и перечитаться от той же правой границы'
    # и дальше идёт уже суженным шагом, не возвращаясь к 30 дням
    assert ("Date ge datetime'2026-02-28T00:00:00' and "
            "Date lt datetime'2026-03-10T00:00:00'") in windows


def test_window_keeps_time_of_day(db, monkeypatch):
    """
    Границы окон — полные datetime, без округления до суток. Дата в 1С хранится со временем, и
    окно, обрезанное до полуночи, либо оставило бы дыру, либо заставило перечитывать сутки.
    """
    rep, calls = _partitioned(db, monkeypatch, lambda flt, skip: 1 if flt else 10)
    monkeypatch.setattr(DataReader, "read_date_bound",
                        lambda self, name, field, *, newest, extra_filter=None:
                        datetime(2026, 3, 20, 14, 25, 37) if newest
                        else datetime(2026, 3, 1, 9, 5, 1))
    rep.full_load("Document_Y", batch_size=10)

    windows = [c for c in calls if c]
    assert windows[0] == "Date ge datetime'2026-03-20T14:25:37'", 'время верхней границы сохранено'
    assert windows[1] == ("Date ge datetime'2026-02-18T14:25:37' and "
                          "Date lt datetime'2026-03-20T14:25:37'"), \
        'шаг вниз сохраняет время суток — стык окон точный'


@pytest.mark.parametrize('failure', [None, ResponseTooLargeError('large bound'),
                                     requests.HTTPError('500', response=_response(500))])
def test_deep_object_without_date_bounds_is_probed_and_read_through(db, monkeypatch, failure):
    """
    Объект глубокий, но границ периода 1С не отдала (в первой строке не оказалось даты — см.
    read_date_bound). Раньше прогон на этом просто заканчивался: в логе «finished», в БД — ровно
    FULL_LOAD_PARTITION_MAX_PAGES страниц, а с mark_missing весь непрочитанный хвост объявлялся
    пропавшим.

    Сюда попадают только объекты, НЕ дочитавшиеся за лимит страниц, то есть заведомо непустые:
    значит отсутствие границы значит «границу взять не удалось», а не «данных нет». Конец истории
    нащупывается пустыми окнами, а остаток добирается хвостовым окном без нижней границы.
    """
    def rows(flt, skip):
        if flt is None:
            return 10                      # первый проход бездонный
        if ' ge ' not in flt:
            return 10 if skip < 120 else 3  # хвостовое окно: только верхняя граница
        return 0                            # пробные окна пусты
    rep, calls = _partitioned(db, monkeypatch, rows)
    def unavailable(*a, **k):
        if failure is not None:
            raise failure
        return None

    monkeypatch.setattr(DataReader, "read_date_bound", unavailable)

    rep.full_load("Document_Y", batch_size=10)

    windows = [c for c in calls if c]
    probes = [c for c in windows if ' ge ' in c]
    # окно вверх + FULL_LOAD_EMPTY_WINDOWS_TO_STOP пустых окон вниз
    assert len(probes) == 1 + FULL_LOAD_EMPTY_WINDOWS_TO_STOP
    assert ' lt ' not in probes[0], 'первое окно открыто вверх'

    tail = [c for c in windows if ' ge ' not in c]
    assert len(tail) == 13, 'хвост дочитывается до конца сплошным $skip'
    assert tail[0].startswith('Date lt '), 'у хвостового окна только верхняя граница'


def test_record_set_register_is_read_by_lambda_windows(db, monkeypatch):
    """
    У регистра, подчинённого регистратору, дата лежит внутри вложенной коллекции RecordSet,
    поэтому окна строятся лямбдой `RecordSet/any(r: r/Period ...)`. Границы у такого объекта не
    спросить — `$orderby` по дате платформа молча игнорирует, — поэтому обход идёт пробными
    окнами от «сейчас» вниз.
    """
    rep = _replicator(db)
    rep.metadata["AccumulationRegister_R"] = MetadataObject(
        "AccumulationRegister_R", {"Recorder": "Guid", "Period": "DateTime"},
        {"Recorder": "Guid", "Recorder_Type": "String"},
        object_key=["Recorder", "Recorder_Type"])
    calls = []
    counter = {"v": 0}

    def fake_read_object(self, object_name, top=None, key_fields=None,
                         extra_filter=None, skip=None):
        calls.append(extra_filter)
        n = 10 if extra_filter is None else 0
        self.clear()
        rows = []
        for _ in range(n):
            counter["v"] += 1
            rows.append({"Recorder": uuid.UUID(int=counter["v"]), "Recorder_Type": "T"})
        if rows:
            self[object_name] = DataObject(rep.metadata["AccumulationRegister_R"], rows)
        return n

    monkeypatch.setattr(DataReader, "read_object", fake_read_object)
    bounds = []
    monkeypatch.setattr(DataReader, "read_date_bound",
                        lambda *a, **k: bounds.append(1))     # звать её тут вообще нельзя
    rep.writer.save = lambda name, obj, full_load_started_at=None: _ZERO_RESULT

    rep.full_load("AccumulationRegister_R", batch_size=10)

    assert bounds == [], 'у регистра границы не спрашивают — $orderby по дате он игнорирует'
    windows = [c for c in calls if c]
    assert windows, 'глубокий регистр обязан читаться окнами'
    assert all(c.startswith('RecordSet/any(r: ') and c.endswith(')') for c in windows), \
        f'фильтр окна обязан быть лямбдой по вложенной коллекции: {windows[:2]}'
    assert windows[0] == ("RecordSet/any(r: r/Period ge datetime'"
                          + windows[0].split("ge datetime'")[1][:19] + "')"), \
        'первое окно открыто вверх'
def test_page_size_does_not_climb_back_after_a_refusal(db, monkeypatch):
    """
    Отказ 1С ставит потолок, и подбор по весу его не перешагивает.

    Вес ответа причину отказа не объясняет: 1С валит сборку страницы во временных файлах, отдав
    перед этим лёгкий ответ. Без потолка первая же удавшаяся страница вернула бы размер к
    batch_size — и следующий запрос снова лёг бы: 500 → уменьшили → успех → вернулись → 500.
    """
    rep = _replicator(db)
    meta = rep.metadata["Catalog_X"]
    calls = []

    def fake_read_object(self, object_name, top=None, key_fields=None,
                         extra_filter=None, skip=None):
        calls.append(top)
        if top > 5:
            raise requests.HTTPError("500", response=_response(500))
        self.clear()
        # Ответ лёгкий: сам по себе он попросил бы у _next_page_size сразу batch_size.
        self.last_response_bytes = 1024
        if len(calls) < 6:
            self[object_name] = DataObject(
                meta, [{"Ref_Key": uuid.UUID(int=i)} for i in range(top)])
            return top
        return 0

    monkeypatch.setattr(DataReader, "read_object", fake_read_object)
    rep.writer.save = lambda name, obj, full_load_started_at=None: _ZERO_RESULT

    rep.full_load("Catalog_X", batch_size=1000)

    assert calls[0] == 20 and calls[1] == 5, 'проба, затем деление на FULL_LOAD_BATCH_DIVISOR'
    assert max(calls[1:]) == 5, f'размер страницы не должен подниматься выше потолка: {calls}'
    assert rep._full_load_page_limit["Catalog_X"] == 5


def test_orderby_is_extended_to_the_whole_primary_key(db, monkeypatch):
    """
    $orderby дополняется остальными полями первичного ключа, даже если страница сортируется по
    одному полю. $skip отсчитывает смещение в выборке, поэтому порядок обязан быть однозначным:
    внутри ничьей (одинаковый Period, разный Code) 1С порядок не гарантирует, и на границе
    страниц это давало и дубли, и потерянные строки.
    """
    md = MetadataReader("http://x")
    md["InformationRegister_Scalar"] = MetadataObject(
        "InformationRegister_Scalar", {"Period": "DateTime", "Code": "Int64", "Note": "String"},
        {"Period": "DateTime", "Code": "Int64"}, object_key=None)
    reader = DataReader("http://x", md)
    captured = []

    class _Resp(FakeResponseMixin):
        ok = True
        text = '<feed xmlns="http://www.w3.org/2005/Atom"></feed>'
        content = text.encode()

    monkeypatch.setattr("onecdc.data_reader.requests.get",
                        lambda url, **kw: (captured.append(url), _Resp())[1])

    # Первая страница и следующая сортируются одинаково — иначе смещение указывало бы в другой
    # порядок строк.
    reader.read_object("InformationRegister_Scalar", top=10, key_fields=["Period"], skip=0)
    assert "$orderby=Period,Code" in captured[-1]
    reader.read_object("InformationRegister_Scalar", top=10, key_fields=["Period"], skip=10)
    assert "$orderby=Period,Code" in captured[-1]

def test_window_title_and_filter(db):
    """Заголовок окна в логе и его $filter, включая открытые границы и режим набора записей."""
    from onecdc.replicator import _Window

    closed = _Window("Date", datetime(2026, 2, 1, 10, 30), datetime(2026, 3, 1))
    up = _Window("Date", datetime(2026, 3, 1), None)
    tail = _Window("Date", None, datetime(2026, 1, 1))

    assert closed.title == "[2026-02-01 10:30:00 .. 2026-03-01 00:00:00)"
    assert up.title == "[2026-03-01 00:00:00 .. +inf)"
    assert tail.title == "[-inf .. 2026-01-01 00:00:00)"

    assert closed.filter == ("Date ge datetime'2026-02-01T10:30:00' and "
                             "Date lt datetime'2026-03-01T00:00:00'")
    assert up.filter == "Date ge datetime'2026-03-01T00:00:00'"
    assert tail.filter == "Date lt datetime'2026-01-01T00:00:00'"
    # Окно без обеих границ фильтровать нечем.
    assert _Window("Date", None, None).filter is None

    # Режим набора записей: обе границы уходят внутрь одной лямбды.
    reg = _Window("Period", datetime(2026, 2, 1), datetime(2026, 3, 1), record_set=True)
    assert reg.filter == ("RecordSet/any(r: r/Period ge datetime'2026-02-01T00:00:00' and "
                          "r/Period lt datetime'2026-03-01T00:00:00')")


def _mark_missing_spy(rep, monkeypatch):
    """Перехватывает шаг пометки: сама пометка здесь не интересна, интересен факт, что прогон до
    неё дошёл."""
    captured = {}

    def spy(self, object_name, keys, started_at, log_id=None, **kwargs):
        captured["called"] = True
        captured.update(kwargs)
        return 0

    monkeypatch.setattr(Replicator, "_mark_missing_rows", spy)
    return captured


def test_a_windowed_run_still_reaches_the_marking_step(db, monkeypatch):
    """
    Глубокий объект уходит в обход окнами и всё равно доходит до пометки пропавших.

    Раньше здесь проверялась связка «окна → перепроверить кандидатов в 1С»: окна идут от свежих к
    старым, и документ, у которого во время прогона поменяли дату, мог не попасть ни в одно из
    них. Перепроверка убрана (спросить 1С об одной строке можно только прямым адресом, а ответ
    «нет такой» приходит кодом 404, неотличимым от отказа инфраструктуры), поэтому такой документ
    теперь помечается — и пометка снимается сама, когда он поступит изменением. Остаётся проверить,
    что шаг пометки при обходе окнами вообще выполняется.
    """
    rep, calls = _partitioned(db, monkeypatch, lambda flt, skip: 1 if flt else 10)
    captured = _mark_missing_spy(rep, monkeypatch)

    rep.full_load("Document_Y", batch_size=10, mark_missing=True)

    assert [c for c in calls if c], 'объект должен был уйти в обход окнами'
    assert captured.get("called"), 'шаг пометки пропавших не выполнен'


def test_a_table_part_cannot_be_loaded_on_its_own(db):
    """
    Прямая выгрузка табличной части запрещена — с именем владельца в сообщении.

    В OData табличная часть существует отдельной сущностью, и full_load листал её плоскими
    строками. Пагинация при этом работала, а запись — нет: DBWriter.save заменяет группу целиком,
    считая, что страница несёт её целиком. Строки одного владельца, разложенные по двум страницам,
    помечали друг друга выпавшими из набора — вторая страница гасила первую. Guard по merged_on не
    помогал: отметка берётся на каждую страницу заново, поэтому первая для второй уже «старая».

    Чинить режим незачем: строки части поступают вложенными в entry владельца и в изменениях, и в
    его полной выгрузке, то есть всегда целой группой.
    """
    rep = _replicator(db)
    try:
        part = "Catalog_X_Rows"
        rep.metadata[part] = MetadataObject(part, {"Ref_Key": "Guid", "LineNumber": "Int64"},
                                            {"Ref_Key": "Guid", "LineNumber": "Int64"},
                                            object_key=["Ref_Key"], is_table_part=True)

        with pytest.raises(ValueError) as err:
            rep.full_load(part)

        message = str(err.value)
        assert "Catalog_X" in message, 'в отказе должно стоять имя владельца — им и грузят'
        assert "table part" in message
        # Владелец грузится как грузился: запрет ровно на прямой вызов части.
        assert rep.metadata.owner_of(part) == "Catalog_X"
    finally:
        rep.close()


def test_the_owner_of_a_table_part_is_still_loadable(db, monkeypatch):
    # Обратная сторона запрета: сам владелец ничего не теряет.
    rep = _replicator(db)
    try:
        rep.metadata["Catalog_X_Rows"] = MetadataObject(
            "Catalog_X_Rows", {"Ref_Key": "Guid", "LineNumber": "Int64"},
            {"Ref_Key": "Guid", "LineNumber": "Int64"}, object_key=["Ref_Key"], is_table_part=True)

        def empty_read(self, object_name, top=None, key_fields=None, extra_filter=None, skip=None):
            self.clear()
            return 0

        monkeypatch.setattr(DataReader, "read_object", empty_read)
        assert rep.full_load("Catalog_X") == 0
    finally:
        rep.close()


# --- Отказ страницы: что лечится уменьшением, а что нет ---

def _failing_once(exc, calls):
    """Стаб read_object: первый вызов падает заданным исключением, дальше отдаёт пустую страницу."""
    def fake_read_object(self, object_name, top=None, key_fields=None,
                         extra_filter=None, skip=None):
        calls.append(top)
        if len(calls) == 1:
            raise exc
        self.clear()
        return 0
    return fake_read_object


@pytest.mark.parametrize("exc, shrinks", [
    (requests.HTTPError("500", response=_response(500)), True),
    (requests.exceptions.ReadTimeout("1С собирает страницу дольше, чем мы ждём"), True),
    (ResponseTooLargeError("страница крупнее потолка"), True),
    (requests.exceptions.ConnectionError("сеть моргнула"), False),
    (requests.exceptions.ConnectTimeout("1С недоступна"), False),
])
def test_only_a_heavy_page_is_shrunk(db, monkeypatch, exc, shrinks):
    """
    Уменьшение страницы — лекарство от «страница тяжела для 1С».

    `ReadTimeout` об этом говорит прямо: read timeout у нас 15 минут, и одна толстая entry на
    десяток мегабайт этого добивается. Раньше он пролетал мимо `except requests.HTTPError`, прогон
    падал, размер страницы не менялся — и через минуту всё начиналось заново с той же страницы.

    А `ConnectionError` о размере не говорит ничего. Уменьшать из-за него вредно: потолок размера
    только опускается и живёт до конца процесса, то есть сетевая икота навсегда замедлила бы
    объект. `ConnectTimeout` сюда же — он и Timeout, и ConnectionError, но говорит о
    недоступности.
    """
    rep = _replicator(db)
    calls = []
    monkeypatch.setattr(DataReader, "read_object", _failing_once(exc, calls))
    rep.writer.save = lambda name, obj, full_load_started_at=None: _ZERO_RESULT

    if shrinks:
        rep.full_load("Catalog_X", batch_size=100)
        assert len(calls) == 2, 'страницу не повторили'
        assert calls[1] < calls[0], 'страница не уменьшилась'
        assert rep._full_load_page_limit["Catalog_X"] == calls[1], 'потолок не опустился'
    else:
        with pytest.raises(type(exc)):
            rep.full_load("Catalog_X", batch_size=100)
        assert "Catalog_X" not in rep._full_load_page_limit, 'потолок опущен без причины'


# --- Выборку 1С не собирает: режем её периодом ---

def _out_of_memory():
    """Отказ сервера приложений 1С: 500 «Недостаточно памяти для получения результата запроса»."""
    return requests.HTTPError("500", response=_response(500))


def _heavy_object(db, monkeypatch, rows_per_selection, *, record_set=True):
    """
    Объект с подменённым чтением. record_set=True — регистр, подчинённый регистратору;
    False — документ с известными границами дат (2026-01-15 ..
    2026-03-20). rows_per_selection(filter, top) — сколько записей отдать выборке (или
    исключение, если 1С её не собирает). Возвращает (rep, имя объекта, calls), calls — пары
    (filter, top) каждого запроса.
    """
    rep = _replicator(db)
    if record_set:
        name, key = "InformationRegister_F", "Recorder_Key"
        meta = MetadataObject(name, {key: "Guid", "Period": "DateTime"},
                              {key: "Guid", "LineNumber": "Int64"}, object_key=[key])
    else:
        name, key = "Document_H", "Ref_Key"
        meta = MetadataObject(name, {key: "Guid", "Date": "DateTime"}, {key: "Guid"},
                              object_key=None)
        monkeypatch.setattr(DataReader, "read_date_bound",
                            lambda self, n, field, *, newest, extra_filter=None:
                            datetime(2026, 3, 20) if newest else datetime(2026, 1, 15))
    rep.metadata[name] = meta
    calls = []
    counter = {"v": 0}

    def fake_read_object(self, object_name, top=None, key_fields=None,
                         extra_filter=None, skip=None):
        calls.append((extra_filter, top))
        n = rows_per_selection(extra_filter, top)
        n = 0 if skip else n
        self.clear()
        rows = []
        for _ in range(n):
            counter["v"] += 1
            row = {key: uuid.UUID(int=counter["v"])}
            if record_set:
                row["LineNumber"] = 1
            rows.append(row)
        if rows:
            self[object_name] = DataObject(meta, rows)
        return n

    monkeypatch.setattr(DataReader, "read_object", fake_read_object)
    rep.writer.save = lambda name, obj, full_load_started_at=None: _ZERO_RESULT
    return rep, name, calls


def _window_start(flt):
    return datetime.fromisoformat(flt.split("ge datetime'")[1][:19])


def _window_end(flt):
    return datetime.fromisoformat(flt.split("lt datetime'")[1][:19])


def _is_closed(flt):
    return ' ge ' in flt and ' lt ' in flt


def _finished(rep):
    log = rep.onecdc_replicator_log.table
    with rep.engine.connect() as conn:
        return conn.execute(select(log.c.finished_at)).scalar_one() is not None


def test_record_set_register_is_windowed_right_away(db, monkeypatch):
    """
    Регистр в режиме набора записей читается окнами сразу, без чтения «как есть».

    На любой запрос 1С поднимает в память сервера приложений все строки выборки и только потом
    отрезает $top. Без фильтра это весь регистр, поэтому ошибка памяти возможна даже на
    $top=1, хотя первым шёл набор из 6 строк, а фильтр «на всё» (`Recorder_Key ne` пустой
    ссылке) падал точно так же. Окно ограничивает выборку, а мелкому регистру обход стоит лишь
    запроса на месяц истории.
    """
    closed = []

    def rows(flt, top):
        assert flt is not None, 'регистр в режиме набора записей без фильтра читать нельзя'
        if _is_closed(flt):
            closed.append(flt)
            return 1 if len(closed) <= 2 else 0
        return 0

    rep, name, calls = _heavy_object(db, monkeypatch, rows)
    rep.full_load(name, batch_size=1000)

    # Оба конца открыты: первое окно — вверх без правой границы, последнее — вниз без левой.
    assert ' ge ' in calls[0][0] and ' lt ' not in calls[0][0]
    assert ' lt ' in calls[-1][0] and ' ge ' not in calls[-1][0]
    assert len(calls) == 1 + 2 + FULL_LOAD_EMPTY_WINDOWS_TO_STOP + 1, \
        'окно вверх, два окна с данными, пустые окна и хвост — и ни одного лишнего запроса'
    assert _finished(rep)


def test_selection_too_heavy_even_for_one_entry_is_cut_by_period(db, monkeypatch):
    """
    Документ, который 1С без фильтра не отдаёт даже по одной записи. Раньше отказ на одной
    записи пробрасывался, прогон падал и через паузу начинался заново с тем же результатом:
    окна включались только у глубокого объекта.

    Теперь такая выборка режется периодом, как глубокая. Потолок размера страницы при этом
    снимается: он выведен из отказов, которые от размера не зависели, и окна, унаследовав его,
    читались бы по одной записи за запрос.
    """
    def rows(flt, top):
        if flt is None:
            raise _out_of_memory()
        return 1

    rep, name, calls = _heavy_object(db, monkeypatch, rows, record_set=False)
    rep.full_load(name, batch_size=1000)

    assert [top for flt, top in calls if flt is None] == [20, 5, 1], \
        'сначала страница уменьшается до одной записи, и только потом выборка режется'
    windows = [(flt, top) for flt, top in calls if flt]
    assert windows, 'выборка обязана была уйти в окна'
    assert all(top == 20 for _, top in windows), \
        f'потолок снят: окна читаются пробной страницей, а не по одной записи: {windows[:3]}'
    assert name not in rep._full_load_page_limit
    assert ' lt ' not in windows[0][0], 'первое окно открыто вверх'
    assert _finished(rep), 'прогон обязан закончиться успехом'


def test_refused_record_set_window_is_narrowed_not_shrunk(db, monkeypatch):
    """
    Регистру в режиме набора записей уменьшение страницы при отказе сервера не помогает: 1С всё
    равно поднимает в память всю выборку окна. Поэтому первое же 500 сужает окно — без двух
    заведомо провальных запросов 20 → 5 → 1.
    """
    refused = []

    def rows(flt, top):
        if _is_closed(flt) and not refused:
            refused.append(flt)
            raise _out_of_memory()
        return 0

    rep, name, calls = _heavy_object(db, monkeypatch, rows)
    rep.full_load(name, batch_size=1000)

    assert [top for flt, top in calls if flt == refused[0]] == [20], \
        'отказанное окно запрошено один раз — страница не уменьшалась'
    closed = [flt for flt, _ in calls if _is_closed(flt)]
    narrowed = closed[1]
    assert _window_end(narrowed) == _window_end(refused[0]), 'тот же отрезок, от того же края'
    assert (_window_end(narrowed) - _window_start(narrowed)).days == 10
    assert name not in rep._full_load_page_limit, 'потолок страницы отказ сервера не ставит'
    assert _finished(rep)


def test_too_large_record_set_page_is_still_shrunk(db, monkeypatch):
    """
    А слишком большой ответ от страницы зависит: меньше наборов — меньше байт. Его по-прежнему
    лечит уменьшение страницы, и окно из-за него не сужается.
    """
    def rows(flt, top):
        if top > 5:
            raise ResponseTooLargeError("страница крупнее потолка")
        return 0

    rep, name, calls = _heavy_object(db, monkeypatch, rows)
    rep.full_load(name, batch_size=1000)

    assert [top for _, top in calls[:2]] == [20, 5]
    assert calls[0][0] == calls[1][0], 'та же выборка, меньше страница'
    assert rep._full_load_page_limit[name] == 5
    closed = [flt for flt, _ in calls if _is_closed(flt)]
    assert closed and all((_window_end(f) - _window_start(f)).days == 30 for f in closed), \
        'окна не сужались'


def test_heavy_open_window_is_cut_as_well(db, monkeypatch):
    """
    Окно вверх `[anchor, +inf)` у регистра прогноза — это весь прогноз на будущее, и 1С может не
    собрать и его. Бросать открытое окно нельзя (за краем потерялись бы строки), поэтому оно
    режется тем же обходом, только вверх, а за пустыми окнами снова читается открытым — уже от
    последнего из них.
    """
    opened = []

    def rows(flt, top):
        if ' lt ' not in flt:                       # открыто вверх
            opened.append(flt)
            if flt == opened[0]:
                raise _out_of_memory()
            return 0
        if ' ge ' not in flt:                       # хвост вниз
            return 0
        anchor = _window_start(opened[0])
        start = _window_start(flt)
        return 1 if anchor <= start < anchor + timedelta(days=60) else 0

    rep, name, calls = _heavy_object(db, monkeypatch, rows)
    rep.full_load(name, batch_size=1000)

    assert all(top == 20 for _, top in calls), 'отказ сервера не уменьшал страницу'
    anchor = _window_start(opened[0])
    upward = [flt for flt, _ in calls if _is_closed(flt) and _window_start(flt) >= anchor]
    # Два окна с данными и FULL_LOAD_EMPTY_WINDOWS_TO_STOP пустых.
    assert len(upward) == 2 + FULL_LOAD_EMPTY_WINDOWS_TO_STOP, upward
    # Встык: левая граница каждого окна вверх — правая предыдущего.
    assert [_window_start(f) for f in upward[1:]] == [_window_end(f) for f in upward[:-1]]
    assert _window_start(upward[0]) == anchor, 'обход вверх начинается от границы открытого окна'

    reopened = [flt for flt in dict.fromkeys(opened) if flt != opened[0]]
    assert reopened and _window_start(reopened[0]) == _window_end(upward[-1]), \
        'за пустыми окнами вверх — снова открытое окно, от правой границы последнего'
    assert any(' ge ' not in flt for flt, _ in calls), 'обход вниз тоже состоялся'


def test_selection_without_a_date_is_not_cut(db, monkeypatch):
    # Резать нечем: отказ на одной записи — по-прежнему ошибка прогона.
    rep = _replicator(db)
    rep.metadata["Catalog_Z"] = MetadataObject("Catalog_Z", {"Ref_Key": "Guid"},
                                               {"Ref_Key": "Guid"}, object_key=None)
    calls = []
    monkeypatch.setattr(DataReader, "read_object", _failing_above(0, calls))

    with pytest.raises(requests.HTTPError):
        rep.full_load("Catalog_Z", batch_size=1000)
    assert [c["top"] for c in calls] == [20, 5, 1]


def test_a_heavy_day_is_an_error(db, monkeypatch):
    """
    Если 1С не собирает даже окно в один день, дробить дальше некуда: на нём в последний раз
    пробуется уменьшение страницы, а потом ошибка пробрасывается — а не превращается в
    бесконечное сужение.
    """
    def rows(flt, top):
        raise _out_of_memory()

    rep, name, calls = _heavy_object(db, monkeypatch, rows)
    with pytest.raises(requests.HTTPError):
        rep.full_load(name, batch_size=1000)

    closed = [flt for flt, _ in calls if _is_closed(flt)]
    spans = [(_window_end(f) - _window_start(f)).days for f in dict.fromkeys(closed)]
    assert spans == [30, 10, 3, 1], f'окно сужается до дня и на нём останавливается: {spans}'
    day = closed[-1]
    assert [top for flt, top in calls if flt == day] == [20, 5, 1], \
        'на однодневном окне страница уменьшается — это последнее средство'
    assert all([f for f, _ in calls].count(w) == 1 for w in dict.fromkeys(closed) if w != day), \
        'окна шире дня сужаются после первого же отказа, без уменьшения страницы'


# --- параметры запросов в логе ---------------------------------------------------------------

def _requests_logged(caplog):
    """
    Строки «что читаем сейчас» — по одной на запрос к 1С, без пометки режима загрузки: её
    дописывает адаптер логгера всем сообщениям сразу, и проверяется она отдельно (ниже).
    """
    return [re.sub(r'^\[[^\]]+\] ', '', r.getMessage())
            for r in caplog.records if '$skip=' in r.getMessage()]


def test_every_request_is_logged_with_its_period_and_paging(db, monkeypatch, caplog):
    """
    Прогон — это десятки запросов к 1С, и по логу должно быть видно, какой из них идёт сейчас:
    период выборки и смещение со страницей. Без этого длинная выгрузка выглядит как молчание.
    """
    rep = _replicator(db)
    meta = rep.metadata["Catalog_X"]
    pages = iter([2, 2, 1])

    def fake_read_object(self, object_name, top=None, key_fields=None,
                         extra_filter=None, skip=None):
        n = next(pages)
        self.clear()
        self[object_name] = DataObject(meta, [{"Ref_Key": uuid.uuid4()} for _ in range(n)])
        return n

    monkeypatch.setattr(DataReader, "read_object", fake_read_object)
    rep.writer.save = lambda name, obj, full_load_started_at=None: _ZERO_RESULT

    with caplog.at_level('INFO', logger='onecdc'):
        rep.full_load("Catalog_X", batch_size=2)

    assert _requests_logged(caplog) == [
        'Full load of Catalog_X: reading the whole object $skip=0 $top=2',
        'Full load of Catalog_X: reading the whole object $skip=2 $top=2',
        'Full load of Catalog_X: reading the whole object $skip=4 $top=2',
    ]


def test_the_logged_period_is_the_one_the_caller_asked_for(db, monkeypatch, caplog):
    """Границы прогона включительны с обеих сторон, поэтому и скобки квадратные — в отличие от
    полуоткрытого окна обхода."""
    rep = _replicator(db)
    monkeypatch.setattr(DataReader, "read_object",
                        lambda self, object_name, **kw: 0)
    rep.writer.save = lambda name, obj, full_load_started_at=None: _ZERO_RESULT

    with caplog.at_level('INFO', logger='onecdc'):
        rep.full_load("Catalog_X", date_field="Date",
                      date_from=date(2026, 8, 1), date_to=date(2026, 8, 31))

    assert _requests_logged(caplog) == [
        'Full load of Catalog_X: reading [2026-08-01 .. 2026-08-31] $skip=0 $top=20']


def test_a_windowed_run_logs_the_window_of_every_request(db, monkeypatch, caplog):
    """У обхода окнами подпись своя — то самое окно, полуоткрытое."""
    rep, name, _ = _heavy_object(db, monkeypatch, lambda flt, top: 0, record_set=True)

    with caplog.at_level('INFO', logger='onecdc'):
        rep.full_load(name, batch_size=1000)

    windows = [m.split(' reading ')[1] for m in _requests_logged(caplog)]
    assert all(w.endswith('$skip=0 $top=20') for w in windows), windows
    # Регистр набора записей идёт окнами сразу, и первое окно — открытое вверх.
    assert windows[0].startswith('[') and ' .. +inf)' in windows[0], windows[0]
    assert any(' .. ' in w and not w.startswith('[-inf') and '+inf' not in w
               for w in windows), 'закрытых окон в обходе не оказалось'


def test_the_request_is_logged_before_it_is_sent(db, monkeypatch, caplog):
    """
    Главное свойство: строка пишется ДО запроса. Запрос, висящий до таймаута чтения (15 минут),
    иначе не оставил бы в логе ничего, и «идёт» было бы не отличить от «встал».
    """
    rep = _replicator(db)

    def explode(self, object_name, top=None, key_fields=None, extra_filter=None, skip=None):
        raise requests.ConnectionError('1C is gone')

    monkeypatch.setattr(DataReader, "read_object", explode)

    with caplog.at_level('INFO', logger='onecdc'):
        with pytest.raises(requests.ConnectionError):
            rep.full_load("Catalog_X", batch_size=2)

    assert _requests_logged(caplog) == [
        'Full load of Catalog_X: reading the whole object $skip=0 $top=2']


def test_the_cost_of_a_page_is_on_debug(db, monkeypatch, caplog):
    """Вес и время ответа нужны, когда разбираются, почему страница ужалась, — на INFO это шум."""
    rep = _replicator(db)
    meta = rep.metadata["Catalog_X"]

    def fake_read_object(self, object_name, top=None, key_fields=None,
                         extra_filter=None, skip=None):
        self.clear()
        self[object_name] = DataObject(meta, [{"Ref_Key": uuid.uuid4()}])
        self.last_response_bytes = 2048
        return 1

    monkeypatch.setattr(DataReader, "read_object", fake_read_object)
    rep.writer.save = lambda name, obj, full_load_started_at=None: _ZERO_RESULT

    with caplog.at_level('DEBUG', logger='onecdc'):
        rep.full_load("Catalog_X", batch_size=2)

    read = [r for r in caplog.records if ': read the whole object' in r.getMessage()]
    assert len(read) == 1 and read[0].levelname == 'DEBUG'
    assert '1 entries' in read[0].getMessage() and '2.0 KB' in read[0].getMessage()


def test_the_request_lines_carry_the_full_load_tag(db, monkeypatch, caplog):
    """Строки прогона идут в общий лог вперемешку с циклом изменений, и без пометки режима было
    бы не понять, к чему относится $skip."""
    rep = _replicator(db)
    monkeypatch.setattr(DataReader, "read_object", lambda self, object_name, **kw: 0)
    rep.writer.save = lambda name, obj, full_load_started_at=None: _ZERO_RESULT

    with caplog.at_level('INFO', logger='onecdc'):
        rep.full_load("Catalog_X", batch_size=2)

    lines = [r.getMessage() for r in caplog.records if '$skip=' in r.getMessage()]
    assert lines and all(line.startswith('[FULL RELOAD] ') for line in lines), lines
