"""Проверяем пользовательские шаблоны, включая включение примеров без ручного подсчёта потоков."""

import re
import signal
import subprocess
import sys
from pathlib import Path
from unittest import mock

import pytest

CONFIG_DIR = Path(__file__).resolve().parent.parent / "config"
RUNNER = CONFIG_DIR / "runner.py"


def _env(monkeypatch, db, **extra):
    # str(url) прячет пароль звёздочками — для подключения нужен полный вид.
    monkeypatch.setenv("ONECDC_DB_URL", db.engine.url.render_as_string(hide_password=False))
    monkeypatch.setenv("ONECDC_ODATA_URL", "http://server/base/odata/standard.odata")
    monkeypatch.setenv("ONECDC_EXCHANGE_NAME", "ДляODATA")
    monkeypatch.setenv("ONECDC_DB_SCHEMA", db.schema)
    for name in ("ONECDC_ODATA_USER", "ONECDC_ODATA_PASSWORD", "ONECDC_QUEUE_GUID",
                 "ONECDC_FULL_LOAD_WORKERS", "ONECDC_POLL_INTERVAL", "ONECDC_LOG_LEVEL"):
        monkeypatch.delenv(name, raising=False)
    for name, value in extra.items():
        monkeypatch.setenv(name, value)


def _uncomment_examples(source: str) -> str:
    for line in ('# dict(table_name="Document_ZakazKlienta", cron="0 3 * * *",',
                 '#      date_field="Date", date_from=timedelta(days=3)),',
                 '# dict(table_name="Catalog_Nomenklatura", cron="0 2 * * 0"),',
                 "# from datetime import timedelta"):
        source = source.replace(line, line.replace("# ", "", 1))
    return source


def _run(source: str, monkeypatch):
    """Исполняет шаблон, подменив пул потоков: сам run_forever нам тут не нужен."""
    monkeypatch.syspath_prepend(str(CONFIG_DIR))
    monkeypatch.setattr(sys, 'argv', [str(RUNNER)])
    namespace = {"__name__": "__main__", "__file__": str(RUNNER)}
    from onecdc import stop_signal

    # Шаблон ставит настоящие обработчики и создаёт Replicator, который запоминает
    # прежних владельцев сигналов. Восстанавливаем обе части даже при ошибке exec:
    # иначе следующий тест зависит от порядка запуска pytest-randomly.
    handlers = {sig: signal.getsignal(sig) for sig in (signal.SIGTERM, signal.SIGINT)}
    installed = stop_signal._handlers_installed
    previous = stop_signal._previous_handlers.copy()
    try:
        with mock.patch("concurrent.futures.ThreadPoolExecutor") as pool, \
                mock.patch("concurrent.futures.as_completed", return_value=[]):
            exec(compile(source, str(RUNNER), "exec"), namespace)
    finally:
        for sig, handler in handlers.items():
            signal.signal(sig, handler)
        stop_signal._handlers_installed = installed
        stop_signal._previous_handlers.clear()
        stop_signal._previous_handlers.update(previous)
    return namespace, pool


@pytest.mark.parametrize('fails', [False, True])
def test_running_template_restores_signal_handlers(monkeypatch, fails):
    from onecdc import stop_signal

    handlers = {sig: signal.getsignal(sig) for sig in (signal.SIGTERM, signal.SIGINT)}
    installed = stop_signal._handlers_installed
    previous = stop_signal._previous_handlers.copy()
    source = '''
import signal
from onecdc import stop_signal
stop_signal.install_signal_handlers()
signal.signal(signal.SIGTERM, lambda *args: None)
signal.signal(signal.SIGINT, lambda *args: None)
'''
    if fails:
        with pytest.raises(RuntimeError, match='startup failed'):
            _run(source + "raise RuntimeError('startup failed')", monkeypatch)
    else:
        _run(source, monkeypatch)
    assert {sig: signal.getsignal(sig) for sig in handlers} == handlers
    assert stop_signal._handlers_installed is installed
    assert stop_signal._previous_handlers == previous


def test_runner_full_load_queues_without_starting_replication(db, monkeypatch):
    from onecdc import Replicator

    _env(monkeypatch, db, ONECDC_AUTOMATIC_FULL_LOAD='false')
    monkeypatch.delenv('ONECDC_ODATA_URL')
    monkeypatch.delenv('ONECDC_EXCHANGE_NAME')
    names = ['Document_ЗаказКлиента', 'Catalog_Номенклатура']
    with Replicator('http://fake/odata/standard.odata', None, engine=db.engine, db_schema=db.schema) as rep:
        rep.metadata._sync_objects(names)
        cmd = [sys.executable, str(RUNNER), '--full-load']
        bad = subprocess.run([*cmd, names[0], 'Unknown'], capture_output=True, text=True, timeout=15)
        assert bad.returncode != 0 and 'Unknown' in bad.stderr
        assert not rep.metadata.list_full_load_required()
        empty = subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=15)
        assert 'Нет доступных объектов' in empty.stdout
        rep.metadata.record_cdc_objects({names[0]})
        bulk = subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=15)
        assert names[0] in bulk.stdout and names[1] not in bulk.stdout
        assert rep.metadata.list_full_load_required() == [names[0]]
        subprocess.run([*cmd, *names], check=True, timeout=15)
        assert set(rep.metadata.list_full_load_required()) == set(names)


def test_the_template_as_shipped_runs_one_loop(db, monkeypatch):
    _env(monkeypatch, db)

    namespace, pool = _run(RUNNER.read_text(), monkeypatch)

    assert pool.call_args.kwargs["max_workers"] == 1, 'как есть в пуле только репликатор'
    engine_pool = namespace["engine"].pool
    assert engine_pool.size() + engine_pool._max_overflow == 2 + 3, 'воркеры выгрузки + постоянные'
    namespace["replicator"].close()


def test_uncommenting_the_examples_is_enough(db, monkeypatch):
    _env(monkeypatch, db)

    namespace, pool = _run(_uncomment_examples(RUNNER.read_text()), monkeypatch)

    assert "HANDLERS" not in namespace and len(namespace["CRON_JOBS"]) == 2
    assert pool.call_args.kwargs["max_workers"] == 3, 'репликатор + два расписания'
    engine_pool = namespace["engine"].pool
    assert engine_pool.size() + engine_pool._max_overflow == 2 + 3 + 2, \
        'и по соединению на каждый свой поток'
    for runnable in namespace["RUNNABLES"]:
        owner = getattr(runnable, "__self__", None)
        if owner is not None and hasattr(owner, "close"):
            owner.close()
    namespace["replicator"].close()


def test_marts_rebuild_queues_only_enabled_mart(db, monkeypatch):
    from dbmerge import rebuild_requested

    _env(monkeypatch, db)
    monkeypatch.syspath_prepend(str(CONFIG_DIR))
    script = CONFIG_DIR / 'runner_marts.py'
    source = script.read_text().replace('# from handlers import ZakazyKlientov,',
                                        'from handlers import ZakazyKlientov,')
    source = source.replace('# ZakazyKlientov,', 'ZakazyKlientov,')
    monkeypatch.setattr(sys, 'argv', [str(script), '--rebuild', 'ZakazyKlientovGrouped'])
    with pytest.raises(SystemExit, match='не включена'):
        exec(compile(source, str(script), 'exec'), {'__name__': '__main__'})
    monkeypatch.setattr(sys, 'argv', [str(script), '--rebuild', 'ZakazyKlientov'])
    with mock.patch('concurrent.futures.ThreadPoolExecutor') as pool:
        exec(compile(source, str(script), 'exec'), {'__name__': '__main__'})
    pool.assert_not_called()
    assert rebuild_requested(db.engine, (db.schema, 'ZakazyKlientov'), schema=db.schema)


def test_empty_marts_need_no_connection(monkeypatch):
    monkeypatch.delenv('ONECDC_DB_URL', raising=False)
    with mock.patch('sqlalchemy.create_engine') as create:
        _, pool = _run((CONFIG_DIR / 'runner_marts.py').read_text(), monkeypatch)
    create.assert_not_called()
    pool.assert_not_called()


@pytest.mark.parametrize('postgres,clickhouse', [(True, False), (False, True), (True, True)])
def test_mart_examples(db, monkeypatch, postgres, clickhouse):
    _env(monkeypatch, db, ONECDC_POLL_INTERVAL='12', ONECDC_CLICKHOUSE_SOURCE_DATABASE='custom_pg')
    monkeypatch.delenv('ONECDC_CLICKHOUSE_URL', raising=False)
    names = []
    if postgres:
        names.extend(['ZakazyKlientov', 'ZakazyKlientovGrouped'])
    if clickhouse:
        pytest.importorskip('clickhouse_connect')
        monkeypatch.setenv('ONECDC_CLICKHOUSE_URL', 'clickhousedb://default:secret@chhost:8123/dwh')
        names.extend(['ZakazyKlientovClickHouse', 'ZakazyKlientovGroupedClickHouse'])
    source = (CONFIG_DIR / 'runner_marts.py').read_text()
    for name in names:
        source = source.replace(f'# from handlers import {name},', f'from handlers import {name},')
        source = source.replace(f'# {name},', f'{name},')
    with mock.patch('dbmerge.request_stop'):
        _, pool = _run(source, monkeypatch)
    assert pool.call_args.kwargs['max_workers'] == len(names)
    calls = pool.return_value.__enter__.return_value.submit.call_args_list
    assert all(call.kwargs == {'poll_interval': 12.0} for call in calls)
    marts = [call.args[0].__self__ for call in calls]
    assert [type(m).__name__ for m in marts] == names
    if clickhouse:
        first, second = marts[-2:]
        assert first.clickhouse is second.clickhouse
        assert first.clickhouse.url.host == 'chhost'
        assert first.database == second.database == 'dwh'
        assert first.source_database == second.source_database == 'custom_pg'


def test_1c_without_authentication_works_here_too(db, monkeypatch):
    """
    Образ без runner.py в той же ситуации работает анонимно, а шаблон требовал обе переменные и
    падал KeyError: одна и та же 1С оказывалась доступной из одной раскладки и недоступной из
    другой.
    """
    _env(monkeypatch, db)

    namespace, _ = _run(RUNNER.read_text(), monkeypatch)

    assert namespace["replicator"]._odata_auth is None
    namespace["replicator"].close()


def test_the_environment_variables_compose_offers_are_honoured(db, monkeypatch):
    """
    docker-compose.yml предлагает их настраивать, README_ENV.md описывает — значит смонтированный
    runner обязан их читать, иначе это иллюзия настройки.
    """
    _env(monkeypatch, db, ONECDC_FULL_LOAD_WORKERS="4", ONECDC_POLL_INTERVAL="15",
         ONECDC_LOG_LEVEL="WARNING", ONECDC_ODATA_USER="odata", ONECDC_ODATA_PASSWORD="secret")

    namespace, _ = _run(RUNNER.read_text(), monkeypatch)

    import logging
    assert namespace["replicator"]._full_load_workers == 4
    engine_pool = namespace["engine"].pool
    assert engine_pool.size() + engine_pool._max_overflow == 4 + 3
    assert namespace["RUNNABLES"][0].keywords == {"interval": 15.0}
    assert logging.getLogger("onecdc").level == logging.WARNING
    assert namespace["replicator"]._odata_auth is not None
    namespace["replicator"].close()
    logging.getLogger("onecdc").setLevel(logging.INFO)


@pytest.mark.parametrize("name", ["ONECDC_DB_URL", "ONECDC_ODATA_URL", "ONECDC_EXCHANGE_NAME"])
def test_a_missing_required_variable_is_named(db, monkeypatch, name):
    # Обязательные — через os.environ[...] намеренно: KeyError называет переменную, и это
    # понятнее, чем падение где-то дальше с пустым адресом.
    _env(monkeypatch, db)
    monkeypatch.delenv(name)

    with pytest.raises(KeyError, match=name):
        _run(RUNNER.read_text(), monkeypatch)


def test_the_template_does_not_pretend_to_read_the_mode():
    # ONECDC_MODE действует только на раскладку без runner.py. Шаблон его не читает — и об этом
    # прямо сказано, иначе настройка выглядела бы действующей.
    source = RUNNER.read_text()
    assert not re.search(r'environ.*ONECDC_MODE', source)
    assert "ONECDC_MODE этот файл НЕ читает" in source


def test_the_connection_ceiling_is_set_by_us_and_not_inherited(db, monkeypatch):
    """
    Потолок — это сумма pool_size и max_overflow, и по умолчанию он на десять больше, чем
    кажется: pool_size=5 на деле удерживает 15 (измерено). Три контейнера дают 45 соединений
    против лимита сервера, и ни одной ошибки до самого упора (CDC-40).

    Деление между частями тоже не случайно: постоянно держим только то, что работает непрерывно,
    остальное берём через overflow — такие соединения закрываются сразу, как отработали.
    """
    _env(monkeypatch, db)

    namespace, _ = _run(RUNNER.read_text(), monkeypatch)

    pool = namespace["engine"].pool
    assert pool.size() == 3, 'постоянная часть — цикл изменений и запас на его запросы'
    assert pool.size() + pool._max_overflow == 2 + 3, 'потолок: воркеры выгрузки сверх постоянных'
    assert pool._pre_ping is True, 'соединение после простоя уже закрыто сервером'
    namespace["replicator"].close()
