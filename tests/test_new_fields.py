"""Полная выгрузка при добавлении поля в уже загруженный объект."""

import logging
from uuid import UUID

import pytest
from sqlalchemy import MetaData, Table, select

from conftest import TEST_QUEUE_GUID
from onecdc import DataObject, Replicator
from onecdc.metadata_reader import MetadataObject


@pytest.mark.parametrize('automatic_full_load,table_part', [
    (True, False), (False, False), (True, True),
])
def test_new_field_in_existing_object(db, automatic_full_load, table_part, caplog):
    caplog.set_level(logging.INFO)
    owner = 'Catalog_X'
    object_name = owner + '_Rows' if table_part else owner
    owner_key = {'Ref_Key': 'Guid'}
    key = dict(owner_key, LineNumber='Int64') if table_part else owner_key
    object_key = ['Ref_Key'] if table_part else None

    with Replicator(odata_url='http://fake', odata_auth=None, exchange_name='Test',
                    queue_guid=TEST_QUEUE_GUID, engine=db.engine, db_schema=db.schema,
                    automatic_full_load=automatic_full_load) as rep:
        metadata = rep.metadata
        metadata[owner] = MetadataObject(owner, owner_key, owner_key)
        old = MetadataObject(object_name, key, key, object_key, is_table_part=table_part)
        metadata[object_name] = old
        metadata._sync_objects(list(metadata))
        metadata.mark_full_loaded(owner)
        assert metadata.was_fully_loaded(owner)

        def save(meta, ref, **values):
            row = dict(Ref_Key=UUID(int=ref), is_deleted_or_empty=False,
                       exchange_message_no=1, **values)
            if table_part:
                row['LineNumber'] = 1
            rep.changes[object_name] = DataObject(meta, [row])
            rep._save_changes()

        save(old, 1)
        assert metadata.list_full_load_required() == [], 'первое создание таблицы — не новое поле'

        new = MetadataObject(object_name, dict(key, Extra='String'), key, object_key,
                             is_table_part=table_part)
        metadata[object_name] = new
        save(new, 2, Extra='новое значение')
        messages = [r for r in caplog.records if f'new columns in {object_name}: Extra' in r.message]
        assert len(messages) == 1
        assert messages[0].levelno == (logging.INFO if automatic_full_load else logging.WARNING)
        assert f'Full load of {owner} ' in messages[0].message

        table = Table(rep.name_mapper.map_object_name(object_name), MetaData(),
                      schema=db.schema, autoload_with=db.engine)
        with db.engine.connect() as conn:
            assert conn.scalars(select(table.c.Extra).order_by(table.c.Ref_Key)).all() == [
                None, 'новое значение',
            ]
        assert metadata.list_full_load_required() == ([owner] if automatic_full_load else [])
        metadata.mark_full_loaded(owner)
        save(new, 3, Extra='ещё одна запись')
        assert metadata.list_full_load_required() == [], 'существующая колонка не назначает повтор'


@pytest.mark.parametrize('automatic_full_load', [True, False])
def test_type_change_logs_automatic_full_load_decision(db, automatic_full_load, caplog):
    caplog.set_level(logging.INFO)
    obj = 'Catalog_X'
    key = {'Ref_Key': 'Guid'}
    with Replicator(odata_url='http://fake', odata_auth=None, exchange_name='Test',
                    queue_guid=TEST_QUEUE_GUID, engine=db.engine, db_schema=db.schema,
                    automatic_full_load=automatic_full_load) as rep:
        def save(field_type, value):
            meta = MetadataObject(obj, dict(key, Extra=field_type), key)
            rep.metadata[obj] = meta
            rep.changes[obj] = DataObject(meta, [{'Ref_Key': UUID(int=1), 'Extra': value}])
            rep._save_changes()

        save('String', 'old')
        rep.metadata._sync_objects([obj])
        rep.metadata.mark_full_loaded(obj)
        save('Double', 42)

        level = logging.INFO if automatic_full_load else logging.WARNING
        decisions = [r for r in caplog.records if 'source column type changed' in r.message]
        assert len(decisions) == 1 and decisions[0].levelno == level
        assert not any('new columns in Catalog_X: Extra' in r.message for r in caplog.records)
        assert f'Full load of {obj} ' in decisions[0].message
        assert any(r.levelno == level and 'type of Extra changed' in r.message for r in caplog.records)
        assert rep.metadata.list_full_load_required() == ([obj] if automatic_full_load else [])


def test_order_is_durable_before_ddl(db, monkeypatch, caplog):
    from sqlalchemy import inspect
    name = 'Catalog_X'
    key = {'Ref_Key': 'Guid'}
    with Replicator(odata_url='http://fake', odata_auth=None, exchange_name='Test',
                    queue_guid=TEST_QUEUE_GUID, engine=db.engine, db_schema=db.schema) as rep:
        old = MetadataObject(name, key, key)
        new = MetadataObject(name, dict(key, Extra='String'), key)
        rep.metadata[name] = old
        rep.metadata._sync_objects([name])
        rep.metadata.mark_full_loaded(name)
        rep.writer.save(name, DataObject(old, [{'Ref_Key': UUID(int=1)}]))
        rep.metadata[name] = new
        rep.changes[name] = DataObject(new, [{'Ref_Key': UUID(int=2), 'Extra': 'new'}])

        def fail(*args, **kwargs):
            raise RuntimeError('outage')

        with monkeypatch.context() as mp:
            mp.setattr(rep.metadata, 'require_full_load', fail)
            with pytest.raises(RuntimeError, match='outage'):
                rep._save_changes()
        assert 'Extra' not in {c['name'] for c in inspect(db.engine).get_columns(name, schema=db.schema)}
        assert 'queued:' not in caplog.text
        with monkeypatch.context() as mp:
            mp.setattr(rep.writer, '_exec_merge', fail)
            with pytest.raises(RuntimeError, match='outage'):
                rep._save_changes()
        assert 'Extra' in {c['name'] for c in inspect(db.engine).get_columns(name, schema=db.schema)}
        assert rep.metadata.list_full_load_required() == [name]
        rep._save_changes()
        assert rep.metadata.list_full_load_required() == [name]