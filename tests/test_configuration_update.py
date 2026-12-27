"""Воспроизведение обновления trade_demo1 без живой 1С. PostgreSQL настоящий."""

import json
from datetime import datetime
from decimal import Decimal
from http import HTTPStatus
from pathlib import Path

import pytest
import requests
from sqlalchemy import DateTime, MetaData, Numeric, String, Table, select

from conftest import TEST_QUEUE_GUID
from onecdc import Replicator


RESPONSES = Path(__file__).parent / 'responses' / 'config_update'
FRAGMENTS = json.loads((RESPONSES / 'field.json').read_text(encoding='utf-8'))
ORDER = 'Document_ЗаказКлиента'
FIELD = 'НовоеПоле'
REF = '11111111-1111-1111-1111-111111111111'


def metadata(kind=None):
    prop = FRAGMENTS[kind]['property'] if kind else ''
    return f'''<edmx:Edmx xmlns:edmx="http://schemas.microsoft.com/ado/2007/06/edmx">
      <edmx:DataServices><Schema xmlns="http://schemas.microsoft.com/ado/2009/11/edm" Namespace="StandardODATA">
      <EntityType Name="{ORDER}"><Key><PropertyRef Name="Ref_Key"/></Key>
      <Property Name="Ref_Key" Type="Edm.Guid" Nullable="false"/>{prop}
      </EntityType></Schema></edmx:DataServices></edmx:Edmx>'''


def package(fragment=''):
    return f'''<feed xmlns:d="d" xmlns:m="m"><entry><category term="StandardODATA.{ORDER}"/>
      <content><m:properties><d:Ref_Key>{REF}</d:Ref_Key>{fragment}</m:properties></content>
      </entry></feed>'''


def replay(monkeypatch, steps):
    """Проверяем и порядок запросов: при блокировке нельзя подтвердить пакет."""
    unexpected = []

    def send(session, request, **kwargs):
        if not steps or steps[0][0] not in request.url:
            unexpected.append(request.url)
            raise AssertionError(request.url)
        _, body = steps.pop(0)
        response = requests.Response()
        response.encoding = 'utf-8'
        if isinstance(body, Path):
            response.status_code = int(body.stem.split('-')[-1])
            response.reason = HTTPStatus(response.status_code).phrase
            response._content = body.read_bytes()
        else:
            response.status_code = 200
            response._content = body.encode()
        response._content_consumed = True
        return response

    monkeypatch.setattr(requests.Session, 'send', send)
    return unexpected


def poll(number, feed):
    nodes = json.dumps({'value': [{'Ref_Key': TEST_QUEUE_GUID, 'ReceivedNo': number - 1}]})
    return [('ExchangePlan_', nodes), ('SelectChanges', feed)]


def test_configuration_lock_startup_and_running_cycle(db, monkeypatch, caplog):
    locked = RESPONSES / 'metadata-403.json'
    steps = [('$metadata', locked), ('$metadata', metadata('String')),
             *poll(1, '<feed/>'), ('$metadata', locked),
             ('ExchangePlan_', RESPONSES / 'nodes-403.json'),
             ('$metadata', metadata('String')), *poll(1, package('<d:НовоеПоле/>')),
             ('NotifyChangesReceived', '')]
    unexpected = replay(monkeypatch, steps)
    waits = []
    monkeypatch.setattr('onecdc.stop_signal.StopSignal.wait', lambda self, d: waits.append(d))
    with Replicator('http://fake', None, db.engine, exchange_name='Test', queue_guid=TEST_QUEUE_GUID,
                    db_schema=db.schema, metadata_refresh_cycles=1, automatic_full_load=False) as rep:
        rep.run_forever(interval=1, max_iterations=4)
        assert not unexpected and not steps and waits == [2, 1, 2]
        assert 'База данных заблокирована' in caplog.text
        assert 'continuing CDC with the last snapshot' in caplog.text
        assert 'permanent error' not in caplog.text
        assert rep.changes[ORDER].data[FIELD] == [None]
        table = Table(rep.name_mapper.map_object_name(ORDER), MetaData(), schema=db.schema,
                      autoload_with=db.engine)
        with db.engine.connect() as conn:
            assert str(conn.scalar(select(table.c.Ref_Key))) == REF


def test_restart_without_available_worker(db, monkeypatch, caplog):
    steps = [('$metadata', metadata('String')), ('ExchangePlan_', RESPONSES / 'nodes-502.html'),
             *poll(1, '<feed/>')]
    unexpected = replay(monkeypatch, steps)
    waits = []
    monkeypatch.setattr('onecdc.stop_signal.StopSignal.wait', lambda self, d: waits.append(d))
    with Replicator('http://fake', None, db.engine, exchange_name='Test', queue_guid=TEST_QUEUE_GUID,
                    db_schema=db.schema, automatic_full_load=False) as rep:
        rep.run_forever(interval=1, max_iterations=2)
    assert not unexpected and not steps and waits == [2]
    assert 'Свободный рабочий процесс' in caplog.text


@pytest.mark.parametrize('idle', [False, True], ids=['pending-package', 'empty-polls'])
def test_field_evolution(db, monkeypatch, idle):
    """Сжатый интервал refresh; один неподтверждённый пакет, поле без m:type."""
    steps = []
    unexpected = replay(monkeypatch, steps)

    def cycle(*responses):
        steps.extend(responses)
        rep.run_once(notify_changes=False)
        assert not unexpected and not steps and not rep.changes.failed_objects

    def snapshot():
        table = Table(rep.name_mapper.map_object_name(ORDER), MetaData(), schema=db.schema,
                      autoload_with=db.engine)
        with db.engine.connect() as conn:
            row = conn.execute(select(table)).mappings().one()
        assert str(row['Ref_Key']) == REF
        return {c.name: (c.type, row[c.name]) for c in table.c if c.name.startswith('NovoePole')}

    def check_queue(change):
        assert rep.metadata.list_full_load_required() == [ORDER]
        objects = rep.metadata.objects_table
        with db.engine.connect() as conn:
            reason = conn.execute(select(objects.c.full_load_request_reason).where(
                objects.c.object_full_name == ORDER)).scalar_one()
        assert f'{ORDER}: {FIELD} ({change})' in reason
        return reason

    string, number, date = (FRAGMENTS[k] for k in ('String', 'Double', 'DateTime'))
    with Replicator('http://fake', None, db.engine, exchange_name='Test', queue_guid=TEST_QUEUE_GUID,
                    db_schema=db.schema, metadata_refresh_cycles=4, automatic_full_load=True) as rep:
        cycle(('$metadata', metadata()), *poll(1, package()))
        assert snapshot() == {}
        cycle(*poll(1, package(string['empty'])), ('$metadata', metadata('String')))
        kind, value = snapshot()['NovoePole']
        assert isinstance(kind, String) and value is None
        cycle(*poll(1, package(string['written'])))
        assert snapshot()['NovoePole'][1] == '123'

        # «123» успешно разбирается как строка. Тип узнаём лишь перед следующим чтением.
        converted = package(number['converted'])
        cycle(*poll(1, converted))
        assert rep.metadata[ORDER][FIELD] == 'String'
        cycle(('$metadata', metadata('Double')), *poll(1, converted))
        assert 'VARCHAR -> NUMERIC' in check_queue('String -> Double')
        kind, value = snapshot()['NovoePole']
        assert isinstance(kind, Numeric) and value == Decimal('123')
        cycle(*poll(1, package(number['written'])))
        assert snapshot()['NovoePole'][1] == Decimal('7')

        dated = package(date['converted'])
        refresh = ('$metadata', metadata('DateTime'))
        if idle:
            # Без строк метаданные назначают историю, DDL ждёт первую запись.
            cycle(*poll(1, '<feed/>'))
            cycle(*poll(1, '<feed/>'))
            cycle(refresh, *poll(1, '<feed/>'))
            check_queue('Double -> DateTime')
            assert isinstance(snapshot()['NovoePole'][0], Numeric)
            cycle(*poll(1, dated))
        else:
            # На стенде пустая дата в старом пакете не разобралась как число.
            cycle(*poll(1, dated), refresh)
        assert 'NUMERIC -> TIMESTAMP WITHOUT TIME ZONE' in check_queue('Double -> DateTime')
        columns = snapshot()
        kind, value = columns.pop('NovoePole')
        assert isinstance(kind, DateTime) and not kind.timezone and value == datetime.min
        assert len(columns) == 2 and all(name.startswith('NovoePole_Old_') for name in columns)
        assert [v for t, v in columns.values() if isinstance(t, String)] == ['123']
        assert [v for t, v in columns.values() if isinstance(t, Numeric)] == [Decimal('7')]