"""
Оффлайн-тесты entrypoint (python -m onecdc): выбор режима ONECDC_MODE и параметров из окружения.
Конструктор Replicator подменяется — сеть/БД не задействуются.
"""

import pytest

from sqlalchemy.engine import make_url

import onecdc.__main__ as entry
from conftest import TEST_DB_URL


class _FakeReplicator:
    def __init__(self):
        self.calls = []

    def run_once(self, *args, **kwargs):
        self.calls.append(("once", args, kwargs))

    def run_forever(self, *args, **kwargs):
        self.calls.append(("forever", args, kwargs))


def _set_env(monkeypatch, **extra):
    env = {"ONECDC_ODATA_URL": "http://x", "ONECDC_EXCHANGE_NAME": "E",
           "ONECDC_QUEUE_GUID": "Q", "ONECDC_DB_URL": TEST_DB_URL}
    env.update(extra)
    for k, v in env.items():
        monkeypatch.setenv(k, v)


def _patch_replicator(monkeypatch, replicator):
    """Подменяем сам класс: entrypoint собирает оркестратор явным присвоением аргументов, и
    перехватывать надо конструктор, а не фабрику. Аргументы запоминаем — разбор окружения живёт
    теперь в самом entrypoint, и проверять его больше негде."""
    captured = {}

    def fake_constructor(**kwargs):
        captured.update(kwargs)
        return replicator

    monkeypatch.setattr(entry, "Replicator", fake_constructor)
    return captured


def test_main_maps_environment_to_arguments(monkeypatch):
    _set_env(monkeypatch, ONECDC_MODE="once", ONECDC_ODATA_USER="odata",
             ONECDC_ODATA_PASSWORD="secret", ONECDC_DB_SCHEMA="onecdc",
             ONECDC_FULL_LOAD_WORKERS="4", ONECDC_AUTOMATIC_FULL_LOAD="false", ONECDC_VERIFY_SSL="false")
    captured = _patch_replicator(monkeypatch, _FakeReplicator())

    entry.main()

    assert captured["odata_url"] == "http://x"
    assert captured["verify_ssl"] is False
    assert captured["odata_auth"] == ("odata", "secret")
    assert captured["exchange_name"] == "E"
    assert captured["queue_guid"] == "Q"
    assert captured["db_schema"] == "onecdc"
    assert captured["full_load_workers"] == 4
    assert captured["automatic_full_load"] is False
    assert captured["engine"].url.database == make_url(TEST_DB_URL).database


def test_main_without_user_means_no_auth(monkeypatch):
    # Пользователь не задан — авторизации нет; пустой кортеж ридерам не подсунуть.
    _set_env(monkeypatch, ONECDC_MODE="once")
    captured = _patch_replicator(monkeypatch, _FakeReplicator())

    entry.main()

    assert captured["odata_auth"] is None
    assert captured["db_schema"] is None
    assert captured["full_load_workers"] == 2, 'значение по умолчанию'
    assert captured["automatic_full_load"] is True, 'значение по умолчанию'


def test_main_loop_mode(monkeypatch):
    _set_env(monkeypatch, ONECDC_MODE="loop", ONECDC_POLL_INTERVAL="5")
    rep = _FakeReplicator()
    _patch_replicator(monkeypatch, rep)

    entry.main()
    assert rep.calls == [("forever", (), {"interval": 5.0})]


def test_loop_retries_database_connection_but_once_fails(monkeypatch, caplog):
    _set_env(monkeypatch, ONECDC_MODE="loop", ONECDC_POLL_INTERVAL="5")
    rep = _FakeReplicator()
    waits = []
    attempts = []

    def build(**kwargs):
        attempts.append(True)
        if len(attempts) < 3 or entry.os.environ['ONECDC_MODE'] == 'once':
            raise ConnectionError('database unavailable')
        return rep

    monkeypatch.setattr(entry, 'Replicator', build)
    monkeypatch.setattr(entry.StopSignal, 'wait', lambda self, delay: waits.append(delay))
    entry.main()
    assert waits == [5, 10] and rep.calls == [("forever", (), {"interval": 5.0})]
    assert 'Cannot initialize PostgreSQL' in caplog.text

    monkeypatch.setenv('ONECDC_MODE', 'once')
    with pytest.raises(SystemExit, match='database unavailable'):
        entry.main()
    assert waits == [5, 10]


def test_main_loop_is_default(monkeypatch):
    _set_env(monkeypatch)   # без ONECDC_MODE → loop, период по умолчанию 60
    rep = _FakeReplicator()
    _patch_replicator(monkeypatch, rep)

    entry.main()
    assert rep.calls == [("forever", (), {"interval": 60.0})]


def test_main_once_mode(monkeypatch):
    _set_env(monkeypatch, ONECDC_MODE="once")
    rep = _FakeReplicator()
    _patch_replicator(monkeypatch, rep)

    entry.main()
    assert rep.calls == [("once", (), {})]


def test_main_unknown_mode(monkeypatch):
    _set_env(monkeypatch, ONECDC_MODE="bogus")
    _patch_replicator(monkeypatch, _FakeReplicator())

    with pytest.raises(SystemExit):
        entry.main()


def test_main_unknown_flag_value(monkeypatch):
    # "da" в bool() истинно — выключатель, набранный не тем словом, молча остался бы включённым.
    _set_env(monkeypatch, ONECDC_AUTOMATIC_FULL_LOAD="da")
    _patch_replicator(monkeypatch, _FakeReplicator())

    with pytest.raises(SystemExit):
        entry.main()


@pytest.mark.parametrize("days", ["0", "30"])
def test_main_accepts_log_retention_including_unlimited(monkeypatch, days):
    _set_env(monkeypatch, ONECDC_MODE="once", ONECDC_LOG_RETENTION_DAYS=days)
    captured = _patch_replicator(monkeypatch, _FakeReplicator())

    entry.main()

    assert captured["log_retention_days"] == int(days)


@pytest.mark.parametrize("days", ["-1", "0.5", "nan", "inf"])
def test_main_rejects_invalid_log_retention(monkeypatch, days):
    _set_env(monkeypatch, ONECDC_LOG_RETENTION_DAYS=days)

    with pytest.raises(SystemExit, match="ONECDC_LOG_RETENTION_DAYS"):
        entry.main()


@pytest.mark.parametrize("name", ["ONECDC_FULL_LOAD_WORKERS", "ONECDC_POLL_INTERVAL"])
def test_other_numeric_settings_still_require_positive_values(monkeypatch, name):
    _set_env(monkeypatch, ONECDC_MODE="loop", **{name: "0"})
    _patch_replicator(monkeypatch, _FakeReplicator())

    with pytest.raises(SystemExit, match=rf"{name}.*must be positive"):
        entry.main()
