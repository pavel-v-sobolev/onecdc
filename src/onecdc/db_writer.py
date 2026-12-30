"""
Запись прочитанного в целевую БД: DBWriter.

Один вызов save() — один объект 1С: таблица создаётся или расширяется по метаданным, строки
сливаются через dbmerge, исчезнувшие из набора помечаются. Имена таблиц и колонок переводит
NameMapper, типы и первичный ключ приходят из метаданных.
"""

import logging
import random
import time
from datetime import datetime

from sqlalchemy.exc import CompileError, DatabaseError, IntegrityError
from sqlalchemy import (DateTime, Engine, Index, JSON, MetaData, Table, Integer, Numeric, func,
                        inspect, text, tuple_, select, or_, and_, exists)
from sqlalchemy.dialects.postgresql import JSONB
from dbmerge import dbmerge, mergeResult, MergeTracker

from onecdc.data_reader import (DataObject, EXCHANGE_MESSAGE_NO_FIELD, FULL_LOAD_MESSAGE_NO,
                                IS_DELETED_OR_EMPTY_FIELD, VERSION_FIELDS)
from onecdc.db_logs import create_index_if_absent
from onecdc.name_mapper import NameMapper, _short_hash, fit_identifier_length
from onecdc.logging_config import get_logger

logger = get_logger(__name__)

# Диалекты, где JSON-колонку надо объявлять как JSONB (см. save): у postgres-типа json нет
# оператора сравнения, и dbmerge на нём отказывается писать. Список — как в dbmerge.
JSONB_DIALECTS = ('postgresql', 'cockroachdb')

# Служебные поля, которыми управляет dbmerge (момент merge/первой вставки строки).
MERGED_ON_FIELD = 'merged_on'
INSERTED_ON_FIELD = 'inserted_on'

# Порядок сохранения объектов: ссылочные (справочники и родня) → документы → регистры. Документы
# ссылаются на справочники (по *_Key), регистры — на документы (Recorder), поэтому родителей
# сохраняем раньше. Табличные части (Catalog_X_Y / Document_X_Y) попадают в группу своего владельца
# по префиксу. Состав ссылочных классов — см. ENTITY_TYPES в metadata_reader.
SAVE_ORDER_PREFIXES = ('Catalog', 'Document', 'InformationRegister', 'AccumulationRegister',
                       'AccountingRegister')


def _is_unique_violation(error: IntegrityError) -> bool:
    """
    Нарушение уникальности (SQLSTATE 23505) — то, что бывает от гонки. Прочие IntegrityError
    (NOT NULL, внешний ключ) постоянны: повторять их значит трижды сделать одну и ту же работу
    впустую и на столько же отложить понятную ошибку.

    Код берём у драйвера: psycopg2 держит его в pgcode, psycopg3 — в sqlstate.
    """
    orig = getattr(error, 'orig', None)
    return (getattr(orig, 'pgcode', None) or getattr(orig, 'sqlstate', None)) == '23505'


def save_order_key(object_name: str) -> int:
    """Приоритет объекта в порядке сохранения (см. SAVE_ORDER_PREFIXES); неизвестные типы — в конец."""
    for i, prefix in enumerate(SAVE_ORDER_PREFIXES):
        if object_name.startswith(prefix):
            return i
    return len(SAVE_ORDER_PREFIXES)


# Типы, которые для нас одно и то же. VARCHAR/TEXT различаются в Postgres только объявлением, а
# JSON/JSONB — наше собственное поднятие в save(). Всё остальное считаем разными типами: разрядность
# целого тоже меняется не просто так, и запись большого значения в узкую колонку либо падает, либо
# молча теряет дробную часть (NUMERIC → BIGINT Postgres округляет при вставке).
TYPE_EQUIVALENTS = {'TEXT': 'VARCHAR', 'JSON': 'JSONB'}
# Постфикс отставленной в сторону колонки или таблицы (см. DBWriter._retype_changed_columns).
RETIRED_SUFFIX = 'Old'


def _type_name(dialect, type_) -> str | None:
    """
    Получить имя типа без длины и точности: VARCHAR(50) → VARCHAR.

    Ограничения, заданные пользователем, не считаются сменой типа поля в 1С.
    Для NullType возвращается None: неизвестный отражённый тип не изменяется.
    """
    try:
        compiled = dialect.type_compiler_instance.process(type_)
    except (CompileError, AttributeError, TypeError):
        return None
    name = compiled.split('(')[0].strip().upper()
    return TYPE_EQUIVALENTS.get(name, name)


def _retired_name(base: str, salt: str, taken: set[str]) -> str:
    """
    Подобрать свободное имя Имя_Old_хэш4 для сохранения прежней колонки или таблицы.

    Учитывается предел длины идентификатора. Хэш зависит от старого типа; при коллизии
    добавляется случайная соль и поиск повторяется.
    """
    attempt = 0
    while True:
        digest = _short_hash(f'{base}:{salt}:{attempt}' if attempt else f'{base}:{salt}')
        candidate = fit_identifier_length(f'{base}_{RETIRED_SUFFIX}_{digest}')
        if candidate not in taken:
            return candidate
        attempt += 1


class DBWriter:
    """
    Сохранять DataObject в PostgreSQL через dbmerge.

    NameMapper задаёт имена таблиц и колонок, метаданные — типы и первичные ключи.
    Служебные merged_on/inserted_on отражают запись данных; индекс по merged_on
    используется обработчиками. Журнал загрузок ведёт Replicator.

    В режиме полной выгрузки save ограничивает обновление и вставку условиями
    по отметке страницы и владению объектом. Обычные пакеты изменений записываются
    без защиты снимка; порядок пакетов обеспечивает Replicator.

    Args:
        engine: Готовый SQLAlchemy Engine целевой БД.
        name_mapper: Общий `NameMapper` для имён таблиц и колонок.
        schema: Схема целевых таблиц; `None` — схема БД по умолчанию.
        temp_schema: Сохраняется для совместимости; не влияет на временные таблицы merge.
        lease_guard: Функция без аргументов, возвращающая SQL-условие владения захватом
            полной выгрузки; `None` — не добавлять это условие.
        request_full_load: Функция, которой передаётся имя объекта при смене типа колонки;
            `None` — не запрашивать полную выгрузку при смене типа.
        tracker: Внешний `MergeTracker` для записи в журнал dbmerge; `None` — без журнала.
        type_change_log_level: Уровень сообщения о переименовании колонки или таблицы.
        before_schema_change: Обработчик перед DDL существующей таблицы. Получает имя объекта,
            новые колонки, изменения типов и список ключевых колонок со сменой типа.
        full_load_handle: Функция, возвращающая захват текущего прогона для dbmerge.
    """

    def __init__(self, engine: Engine, name_mapper: NameMapper, schema: str | None = None,
                 temp_schema: str | None = None, lease_guard=None, request_full_load=None,
                 tracker: MergeTracker | None = None, *, type_change_log_level: int = logging.WARNING,
                 before_schema_change=None, full_load_handle=None):
        # Функция без аргументов, отдающая условие «объект всё ещё наш» (см. _still_ours), либо
        # None. Подставляет её тот, кто ведёт аренду, — writer про захваты ничего не знает.
        self.lease_guard = lease_guard
        self._full_load_handle = full_load_handle
        self.engine = engine
        self.name_mapper = name_mapper
        self.schema = schema
        # Схема промежуточных таблиц dbmerge. None — та же, что у данных (умолчание dbmerge).
        # Отдельная схема удобна тем, что в ней по определению нет ничего ценного: временную
        # таблицу, оставшуюся после падения процесса, там видно и не жалко удалить.
        # Промежуточную таблицу merge dbmerge на PostgreSQL заводит настоящей TEMPORARY, в
        # сессионной схеме, и переданную схему обнуляет сам. Поле оставлено как было принято
        # (его читают снаружи), но в dbmerge больше не уходит.
        self.temp_schema = temp_schema
        # Таблицы, для которых индекс по merged_on уже обеспечен в этом процессе (чтобы не рефлексить
        # и не дёргать checkfirst на каждом save).
        self._indexed_tables: set[str] = set()
        # Функция «этому объекту нужна полная выгрузка» либо None. Подставляет её тот, кто ведёт
        # реестр объектов: writer знает про смену типа колонки, но не про план обмена.
        self._request_full_load = request_full_load
        self._before_schema_change = before_schema_change
        self._type_change_log_level = type_change_log_level
        # Таблицы, у которых состав типов уже сверен в этом процессе (см. _retype_changed_columns).
        self._retyped_tables: dict[str, tuple] = {}
        # Журнал merges (dbmerge.tracking) для витрин. None — журнал не ведём, как раньше.
        self.tracker = tracker

    def save(self, object_name: str, data_object: DataObject,
             full_load_started_at: datetime | None = None,
             always_touch: bool = False) -> mergeResult | None:
        """
        Сохраняет один объект через dbmerge.

        Режим изменений (full_load_started_at=None, по умолчанию): для регистров/табличных частей —
        scoped-удаление по object_key (набор группы заменяется целиком), для документов/справочников —
        чистый upsert по ключу. Изменения авторитетны, поэтому guard'ами не ограничиваются.

        Режим полной выгрузки (передан full_load_started_at — отметка этой страницы: граница по
        реестру незавершённых merge, взятая перед её чтением, см. Replicator._load_pages):
        применяются guard'ы по merged_on, чтобы устаревший снимок не затирал изменения, пришедшие
        уже после этой отметки:
        - документ/справочник: upsert без удаления + update_condition (перезаписываем строку, только
          если её не переписывали с момента отметки; удаление у документов мягкое — строка остаётся,
          это update);
        - регистр/табличная часть: own-or-skip группы целиком — держится на допущении «страница
          несёт группу целиком», которое у каждого класса обеспечено по-своему (см. DESIGN.md,
          «Регистр бухгалтерии: то же правило, другое основание»):
          scoped-удаление с guard'ом, update_condition и insert_condition, чтобы «горячую» группу
          (есть строка, переписанная изменением после отметки — см. _group_not_touched_since) не
          трогать, а остальные заменить снимком.

        Строки старше отметки страницы снимок перезаписывает — это и делает полную выгрузку способом
        выровнять данные, а не только добить то, что ни разу не менялось.

        always_touch=True (режим изменений, пока по объекту идёт полная выгрузка):
        принудительное обновление двигает merged_on на каждом пакете,
        даже ничего не поменявший. Это единственный способ отличить «строку никто не переписывал»
        от «строку никто не подтверждал», а для защиты снимка важен именно второй факт: очередь 1С
        хранит ссылки на объекты, а не значения, поэтому изменение «туда и обратно» поступает
        одним пакетом с исходным значением — для БД это no-op, а для снимка, прочитавшего страницу
        между этими двумя правками, след обязателен. Иначе снимок запишет устаревшее поверх
        подтверждённого, и ни один сигнал об этом не придёт (см. Replicator._skip_compare_allowed).

        Возвращает mergeResult, либо None на ранних выходах (пустой набор / нет метаданных) —
        лог загрузки принимает None (write_result тогда просто не прибавляет счётчики).
        """
        if data_object.data_length == 0:
            return None

        logger.info(f"Saving {data_object.data_length} records of {object_name}")
        metadata_obj = data_object.metadata_obj
        if metadata_obj is None or not metadata_obj.primary_key:
            logger.warning(f'No metadata/primary key for {object_name}, skipping save')
            return None

        table_name = self.name_mapper.map_object_name(object_name)

        col_map = self.name_mapper.get_column_mapping(list(data_object.data.keys()), object_name)
        records = data_object.to_records_mapped(col_map)

        key = [self.name_mapper.map_field_name(k, object_name) for k in metadata_obj.primary_key]
        data_types = {self.name_mapper.map_field_name(col, object_name): typ
                      for col, typ in metadata_obj.get_column_types().items()}
        # JSON-колонку (субконто регистра бухгалтерии) на postgres поднимаем до JSONB: dbmerge
        # сравнивает старое значение с новым через IS DISTINCT FROM, а у типа json такого
        # оператора нет, поэтому запись с обычным JSON завершится ошибкой.
        if self.engine.dialect.name in JSONB_DIALECTS:
            data_types = {col: JSONB() if isinstance(typ, JSON) and not isinstance(typ, JSONB)
                          else typ for col, typ in data_types.items()}

        # Служебные отметки строки — С поясом: это моменты нашей записи, а не время 1С (см.
        # DB_NOW_WITH_TIMEZONE). Задаём их тип явно, иначе dbmerge заведёт колонку наивной, и
        # новая таблица снова поехала бы со старой болезнью. Действующие таблицы приводит
        # align_merge_timestamps на старте.
        data_types[MERGED_ON_FIELD] = DateTime(timezone=True)
        data_types[INSERTED_ON_FIELD] = DateTime(timezone=True)

        # Тип поля мог поменяться в 1С — сверяем ДО merge: dbmerge заводит недостающие колонки,
        # но тип существующей не меняет, и запись упёрлась бы в несовместимость типов.
        incoming = frozenset(records[0])
        signature = (incoming, tuple(key), tuple((col, type(t)) for col, t in data_types.items()))
        if self._retyped_tables.get(table_name) != signature:
            self._retype_changed_columns(table_name, object_name, data_types, key, incoming)

        object_key = metadata_obj.object_key
        started_at = full_load_started_at
        scope = 'full_load' if started_at is not None else 'changes'
        skip_compare = self._noisy_fields(records, object_name)

        # Оба ветвления — в замыкании: merge одной таблицы могут идти одновременно из разных
        # потоков (страница полной выгрузки и пакет изменений), и такой merge повторяют целиком.
        def run_merge() -> mergeResult:
            if not object_key:
                # Документ/справочник (одна запись по ключу): чистый upsert без удаления.
                with dbmerge(engine=self.engine, table_name=table_name, data=records,
                             key=key, data_types=data_types,
                             merged_on_field=MERGED_ON_FIELD, inserted_on_field=INSERTED_ON_FIELD,
                             skip_compare_fields=skip_compare, force_update=always_touch,
                             delete_mode='no', schema=self.schema) as merge:
                    return self._exec_merge(
                        merge, scope=scope,
                        insert_condition=self._still_ours() if started_at is not None else None,
                        update_condition=self._not_touched_since(merge.table, started_at)
                                         if started_at is not None else None)

            # Регистр/табличная часть: набор по object_key целиком заменяет существующий.
            # Выпавшие из набора строки помечаем, а не удаляем: исчезновение строки — такое же
            # событие, как изменение, и без следа его не увидит ни обработчик (нечему поднять
            # merged_on), ни guard полной выгрузки. Помечаем только те группы, что пришли в наборе.
            mapped_object_key = [self.name_mapper.map_field_name(k, object_name)
                                 for k in object_key]
            with dbmerge(engine=self.engine, table_name=table_name, data=records,
                         key=key, data_types=data_types,
                         merged_on_field=MERGED_ON_FIELD, inserted_on_field=INSERTED_ON_FIELD,
                         skip_compare_fields=skip_compare, force_update=always_touch,
                         delete_mode='mark',
                         delete_mark_field=self.name_mapper.map_field_name(
                             IS_DELETED_OR_EMPTY_FIELD, object_name),
                         delete_mark_values=self._resource_reset_values(metadata_obj, records,
                                                                        object_name),
                         schema=self.schema) as merge:
                scoped = self._scoped_delete_condition(merge.table, merge.temp_table,
                                                       mapped_object_key)
                if started_at is None:
                    return self._exec_merge(merge, scope=scope, delete_condition=scoped)
                # own-or-skip группы: не трогаем то, что переписано после старта прогона.
                return self._exec_merge(
                    merge, scope=scope,
                    delete_condition=and_(scoped, self._not_touched_since(merge.table, started_at)),
                    update_condition=self._not_touched_since(merge.table, started_at),
                    insert_condition=self._group_not_touched_since(
                        merge, mapped_object_key, started_at, object_name))

        try:
            result = self._merge_with_retry(run_merge, table_name)
        except DatabaseError as exc:
            self._retyped_tables.pop(table_name, None)
            # Конкурирующий CDC/снимок мог добавить ту же колонку после нашей проверки.
            if getattr(exc.orig, 'pgcode', None) != '42701':
                raise
            self._retype_changed_columns(table_name, object_name, data_types, key, incoming)
            result = self._merge_with_retry(run_merge, table_name)
        self._retyped_tables[table_name] = signature
        self._ensure_merged_on_index(table_name)
        return result

    def _exec_merge(self, merge, *, scope, **exec_kwargs):
        """Запустить merge, записав его в журнал, если трекер задан."""
        if self.tracker is None:
            return merge.exec(**exec_kwargs)
        if scope == 'full_load' and self._full_load_handle is not None:
            exec_kwargs['lease_handle'] = self._full_load_handle()
        _, result = self.tracker.exec_merge(merge, scope=scope, **exec_kwargs)
        return result

    # Сколько раз повторяем merge, упёршийся в уникальный ключ, и с какой паузой (секунды,
    # с разбросом). Разброс важен: два писателя, столкнувшиеся синхронно, без него так же
    # синхронно и повторились бы.
    MERGE_ATTEMPTS = 3
    MERGE_RETRY_DELAY = (0.05, 0.3)

    def _merge_with_retry(self, run_merge, table_name: str) -> mergeResult | None:
        """
        Повторяет merge, упавший на нарушении уникальности.

        Одну таблицу пишут одновременно: страница полной выгрузки и пакет изменений — разные
        потоки, а то и разные процессы. Фаза вставки dbmerge ищет недостающие строки анти-джойном
        (`WHERE target.pk IS NULL`), и при READ COMMITTED обе конкурентные вставки одного ключа
        через него проходят — проигравшая упирается в первичный ключ. Измерено: два потока на один
        ключ дают столкновение примерно в 40% случаев.

        Цена несимметрична, поэтому повтор здесь и нужен: пакет изменений повторится сам и
        идемпотентно, а страница валит весь прогон полной выгрузки, и он уходит в паузу до
        получаса (см. _page_too_heavy).

        Повтор, а не `ON CONFLICT DO NOTHING` в самой вставке, по одной причине: дубль ключа
        внутри пачки — это ошибка вычисления ключа (так вскрывались CDC-13 и CDC-14), и падать
        она обязана громко. На уровне SQL эти два случая неразличимы, а повтор их разделяет сам:
        гонка на второй попытке исчезает (строку уже вставил сосед, её подхватывает фаза UPDATE),
        а наш дубль воспроизводится и после последней попытки падает, как падал.
        """
        for attempt in range(1, self.MERGE_ATTEMPTS + 1):
            try:
                return run_merge()
            except IntegrityError as error:
                if not _is_unique_violation(error) or attempt == self.MERGE_ATTEMPTS:
                    raise
                logger.warning("Merge of %s hit a unique key (attempt %s of %s): another writer "
                               "inserted the same row — retrying", table_name, attempt,
                               self.MERGE_ATTEMPTS)
                time.sleep(random.uniform(*self.MERGE_RETRY_DELAY))

    def _noisy_fields(self, records: list[dict], object_name: str) -> list[str]:
        """
        Поля, отличие в которых само по себе не считается изменением строки (skip_compare_fields):
        exchange_message_no и версия данных меняются при каждой записи объекта в 1С, даже если ни
        один реквизит не изменился. Без этого шумный объект переписывал бы строку впустую, поднимая
        merged_on — а на merged_on завязаны и инкрементальная материализация, и guard'ы полной
        выгрузки. Писаться поля при этом продолжают: строку обновило что-то другое — обновятся и они.

        Версия данных ищется под обоими известными именами (VERSION_FIELDS): как поле называется в
        ответе, зависит от платформы, а не от нас. Берём те, что есть в записи.
        """
        present = records[0].keys()
        candidates = (EXCHANGE_MESSAGE_NO_FIELD, *VERSION_FIELDS)
        return [col for col in (self.name_mapper.map_field_name(c, object_name)
                                for c in candidates) if col in present]

    def _resource_reset_values(self, metadata_obj, records: list[dict],
                               object_name: str) -> dict:
        """
        Чем ещё пометить строку, выпавшую из набора (delete_mark_values): числовые ресурсы регистра
        гасим в NULL. SUM игнорирует NULL, поэтому итог остаётся верным даже в запросе, забывшем
        фильтр по is_deleted_or_empty. Строковые ресурсы не трогаем — суммировать их некому.

        Берём только те ресурсы, что есть в текущем наборе: dbmerge требует существующую колонку,
        а таблицу он создаёт по этим же данным (набор из одной фиктивной записи ресурсов не несёт).
        Ресурсы известны не всегда — классификация полей опирается на виртуальные таблицы 1С
        (см. _classify_register_fields); нет их — гасить нечего.
        """
        column_types = metadata_obj.get_column_types()
        present = records[0].keys()
        values = {}
        for resource in metadata_obj.resources:
            column = self.name_mapper.map_field_name(resource, object_name)
            if column in present and isinstance(column_types.get(resource), (Integer, Numeric)):
                values[column] = None
        return values

    def db_now(self) -> datetime:
        """
        Текущее время ПО часам БД — момент старта прогона полной выгрузки. Берётся из БД, а не из
        Python, чтобы сравниваться с merged_on и временем заказа выгрузки. Вызывать
        один раз на прогон, до чтения первой страницы: старт заведомо раньше любого чтения, поэтому
        отметка защищает с запасом.

        Отметка нужна для подтверждения заказа и пометки пропавших строк (см. full_load_keys).
        Guard'ы страниц используют границу журнала dbmerge (MergeTracker.safe_boundary):
        «сейчас» перешагнуло бы строки, уже помеченные прошедшим
        merged_on, но ещё не закоммиченные.

        clock_timestamp() возвращает фактическое время с часовым поясом, а не начало транзакции.
        """
        with self.engine.connect() as conn:
            return conn.scalar(select(func.clock_timestamp()))

    # Guard'ы полной выгрузки по merged_on. Смысл один на все три: снимок читается долго и к моменту
    # записи может устареть, поэтому он не трогает то, что переписали уже после отметки его страницы.
    # Всё, что старше отметки, снимок вправе перезаписать — данные из 1С он прочитал позже, значит
    # они не старее. merged_on IS NULL — строка из времён, когда поля ещё не было: считаем старой.
    #
    # Сравниваются, по сути, не отметки времени, а порядок чтения из 1С; отметки лишь позволяют его
    # восстановить: merged_on < started_at => транзакция изменения началась до метки => пакет пришёл
    # из 1С до метки => страница выгрузки (её читают уже после метки) не старее. Поэтому не страшно,
    # что now() в PostgreSQL — время начала транзакции и коммит может лечь позже метки.
    # Условие корректности: merged_on строки никогда не должен быть раньше момента получения пакета
    # из 1С. Сейчас так и есть — его штампует dbmerge в момент записи. Сломается, если брать его из
    # поля 1С или переиспользовать отметку прошлой загрузки.

    def _not_touched_since(self, table, started_at: datetime):
        """
        update_condition/delete_condition: трогаем целевую строку, только если её не переписывали
        с момента старта прогона — и только пока объект всё ещё наш (см. _still_ours).
        """
        col = table.c[MERGED_ON_FIELD]
        fresh = or_(col.is_(None), col < started_at)
        ours = self._still_ours()
        return fresh if ours is None else and_(fresh, ours)

    def _still_ours(self):
        """
        Условие «аренда объекта всё ещё наша», вшиваемое прямо в запись снимка. None — арендой
        никто не управляет (прямой вызов save, тесты), тогда условия нет.

        Зачем внутри записи, а не проверкой перед ней. Страница выгрузки пишется минутами, а
        проверка «до» к моменту записи давно устарела: мы могли замолчать на весь TTL уже после
        неё. Условие внутри оператора проверяет СУБД **в момент записи** — это настоящий fencing,
        а не наше собственное обещание. Для короткого действия (подтверждение пакета) хватает
        проверки рядом, для длинного — нет.
        """
        return self.lease_guard() if self.lease_guard is not None else None

    def _group_not_touched_since(self, merge, mapped_object_key: list[str], started_at: datetime,
                                 object_name: str):
        """
        insert_condition: не вставлять строку в группу (по object_key), где хоть одну строку
        переписал поток изменений после старта прогона — иначе снимок воскресил бы строку,
        удалённую изменением. В insert-фазе строки по PK ещё нет, поэтому проверяем на уровне
        группы коррелированным NOT EXISTS по отдельному алиасу целевой таблицы.

        «Поток изменений, а не мы сами» — по номеру пакета, и без этого уточнения guard ловил
        собственную вставку. dbmerge выполняет фазы в порядке UPDATE → INSERT и штампует
        обновлённым строкам merged_on = now(), то есть время после отметки страницы. Группа, в
        которой снимок обновил хоть одну строку, становилась «горячей» для своей же вставки: новые
        строки этой группы не вставлялись никогда, и полная выгрузка не сходилась за один прогон
        (страница [1 изменена, 2, 3 новая] давала в таблице только 1 и 2).

        Отличить своё от чужого в момент вставки больше нечем: строка с merged_on >= started_at
        может быть и нашей, и чужой, а каким merged_on был ДО нашего UPDATE, в операторе уже не
        видно. Сравнивать вместо этого с отметкой, взятой после своей фазы UPDATE, нельзя: тогда
        перестают блокировать вставку изменения, пришедшие за время чтения страницы, — а это и есть
        основное окно опасности, минуты против миллисекунд.

        Номер пакета такой след даёт точно: полная выгрузка пишет FULL_LOAD_MESSAGE_NO, поток
        изменений — номер сообщения 1С (всегда >= 1). Обе пометки полной выгрузки, поднимающие
        merged_on в обход save (mark_missing, mark_orphaned_table_part), идут после всех страниц
        прогона и внутрь этого окна не попадают.

        NULL считаем чужим (is_distinct_from): это строка, записанная до появления колонки, и
        толковать её в свою пользу незачем.
        """
        message_no_field = self.name_mapper.map_field_name(EXCHANGE_MESSAGE_NO_FIELD, object_name)
        g = merge.table.alias()
        conds = [g.c[col] == merge.temp_table.c[col] for col in mapped_object_key]
        conds.append(g.c[MERGED_ON_FIELD] >= started_at)
        if message_no_field in g.c:
            conds.append(g.c[message_no_field].is_distinct_from(FULL_LOAD_MESSAGE_NO))
        else:
            # Колонку ведёт библиотека (её проставляет DataReader каждой записи), и без неё автора
            # строки не определить. Остаёмся на осторожной стороне — группу не трогаем, — но молчать
            # об этом нельзя: снаружи это выглядит как «полная выгрузка не добирает строки».
            logger.warning("%s has no %s column: full load cannot tell its own writes from changes, "
                           "new rows of touched groups will be skipped",
                           object_name, message_no_field)
        guard = ~exists().where(and_(*conds))
        # Фенсинг аренды: вставка — такая же запись снимка, как update и delete, и процесс,
        # потерявший объект, не вправе делать и её (см. _still_ours).
        ours = self._still_ours()
        return guard if ours is None else and_(guard, ours)

    def target_table(self, table_name: str) -> Table:
        """Table-описание целевой таблицы по отражению из БД. Нужно тем, кто пишет в неё не через
        dbmerge, — например пометке пропавших строк полной выгрузки (см. full_load_keys)."""
        return Table(table_name, MetaData(), schema=self.schema, autoload_with=self.engine)

    def _retype_changed_columns(self, table_name: str, object_name: str,
                                data_types: dict, key: list[str], incoming: frozenset) -> None:
        """
        Тип поля поменялся в 1С — отставляем старое в сторону и даём dbmerge завести новое.

        Без этого прогон просто падал бы: dbmerge заводит недостающие колонки, но тип существующей
        не меняет никогда, и первая же запись упиралась бы в «column is of type uuid but expression
        is of type character varying». Менять тип на месте нельзя и нам: в колонке лежат данные, и
        привести их к новому типу может быть некому (текст → guid), а гадать за пользователя,
        какие строки выбросить, библиотека не вправе.

        Что именно отставляем, зависит от того, входит ли колонка в первичный ключ:

        - **обычная колонка** — переименовывается в `Имя_Old_хэш4`, dbmerge заводит новую рядом;
        - **колонка ключа** — переименовывается таблица целиком.

        Второе не придирка. Postgres тащит constraint за переименованием: колонка остаётся в
        первичном ключе, а `PRIMARY KEY` подразумевает `NOT NULL` — новую в ключ никто не добавит,
        старую больше никто не заполнит, и любая вставка упадёт по not-null (проверено). К тому же
        после смены типа ключа старые строки всё равно неопознаваемы: сопоставить их с источником
        нечем.

        Дальше объекту заказывается полная выгрузка — она наполнит новое историей. Если заказ
        выключен, данные всё равно потекут потоком изменений, просто без истории; поэтому WARNING,
        а не ERROR, и в обоих случаях в сообщении стоит новое имя отставленного — иначе старые
        значения потом не найти.

        При изменении набора входных колонок или ожидаемых типов сверяем заново.
        До любого переименования сообщаем все изменения одним вызовом.
        """
        inspector = inspect(self.engine)
        if not inspector.has_table(table_name, schema=self.schema):
            return                      # таблицы ещё нет — заведёт dbmerge, сверять нечего
        dialect = self.engine.dialect
        actual = {column['name']: column['type']
                  for column in inspector.get_columns(table_name, schema=self.schema)}
        changed = {}
        for column, expected_type in data_types.items():
            if column not in actual:
                continue                # новой колонки ещё нет — это переезд состава, не типа
            expected = _type_name(dialect, expected_type)
            current = _type_name(dialect, actual[column])
            if expected is None or current is None:
                logger.warning("%s.%s: unknown column type, leaving it alone", table_name, column)
                continue
            if expected != current:
                changed[column] = (current, expected)
        key_changed = [column for column in changed if column in key]
        if self._before_schema_change is not None:
            service = {self.name_mapper.map_field_name(f, object_name)
                       for f in (IS_DELETED_OR_EMPTY_FIELD, EXCHANGE_MESSAGE_NO_FIELD)}
            # dbmerge 2.12 создаёт и объявленные, но не переданные в пакете колонки.
            added = (incoming | data_types.keys()) - actual.keys() - service - {MERGED_ON_FIELD, INSERTED_ON_FIELD}
            if added or changed:
                self._before_schema_change(object_name, added, changed, key_changed)
        if not changed:
            return
        if self._request_full_load is not None:
            self._request_full_load(object_name)
        if key_changed:
            self._retire_table(table_name, object_name, changed, key_changed)
        else:
            self._retire_columns(table_name, object_name, changed, set(actual))

    def _retire_columns(self, table_name: str, object_name: str, changed: dict,
                        taken: set[str]) -> None:
        """Отставляет обычные колонки: переименование, новую заведёт dbmerge."""
        preparer = self.engine.dialect.identifier_preparer
        full_name = preparer.format_table(Table(table_name, MetaData(), schema=self.schema))
        for column, (current, expected) in changed.items():
            retired = _retired_name(column, current, taken)
            taken.add(retired)
            with self.engine.begin() as conn:
                conn.execute(text(f'ALTER TABLE {full_name} RENAME COLUMN '
                                  f'{preparer.quote(column)} TO {preparer.quote(retired)}'))
            logger.log(self._type_change_log_level,
                "%s: type of %s changed in 1C (%s -> %s). The old column was renamed to %s and is "
                "no longer written; a full load is needed to fill the new column with history",
                table_name, column, current, expected, retired)

    def _retire_table(self, table_name: str, object_name: str, changed: dict,
                      key_changed: list[str]) -> None:
        """Отставляет таблицу целиком: тип поменялся у колонки первичного ключа."""
        preparer = self.engine.dialect.identifier_preparer
        inspector = inspect(self.engine)
        taken = set(inspector.get_table_names(schema=self.schema))
        retired = _retired_name(table_name, ','.join(sorted(changed)), taken)
        full_name = preparer.format_table(Table(table_name, MetaData(), schema=self.schema))
        with self.engine.begin() as conn:
            conn.execute(text(f'ALTER TABLE {full_name} RENAME TO {preparer.quote(retired)}'))
        self._retire_indexes(table_name, retired)
        logger.log(self._type_change_log_level,
            "%s: type of KEY column(s) %s changed in 1C (%s). Renaming the column is impossible — "
            "a primary key column stays in the key and NOT NULL after a rename, and every insert "
            "would fail. The whole table was renamed to %s and a new one will be created empty; "
            "its old rows cannot be matched to the source anyway. A full load is needed to fill "
            "the new table with history",
            table_name, ', '.join(key_changed),
            '; '.join(f'{c}: {old} -> {new}' for c, (old, new) in changed.items()), retired)

    def _retire_indexes(self, table_name: str, retired: str) -> None:
        """
        Уводит за таблицей имена её индексов и первичного ключа.

        Переименование таблицы их НЕ трогает: индекс `ix_<таблица>_merged_on` и constraint
        `<таблица>_pkey` остаются под прежними именами, и новая таблица упирается в занятое имя
        («relation already exists»). Имена индексов живут в одном пространстве имён с таблицами,
        поэтому уводить их надо явно. У первичного ключа Postgres переименует вместе с индексом и
        сам constraint.

        Сбой здесь прогон не роняет: таблица уже переименована, данные целы, а занятое имя индекса
        помешает разве что созданию нового — и об этом будет своя ошибка, по делу.
        """
        inspector = inspect(self.engine)
        names = [index['name'] for index in inspector.get_indexes(retired, schema=self.schema)
                 if index.get('name')]
        primary = (inspector.get_pk_constraint(retired, schema=self.schema) or {}).get('name')
        if primary:
            names.append(primary)
        preparer = self.engine.dialect.identifier_preparer
        schema_prefix = f'{preparer.quote_schema(self.schema)}.' if self.schema else ''
        # Имена индексов живут в одном пространстве с таблицами, поэтому занятыми считаем и те,
        # и другие. Проверка обязательна: совпади имя — переименование упадёт, а create_index_if_absent
        # увидит существующий индекс старой таблицы, решит, что всё сделано, и новая осталась бы
        # без индекса по merged_on. Молча и с тихо просевшими обработчиками.
        taken = set(inspector.get_table_names(schema=self.schema))
        for table in taken.copy():
            taken.update(index['name'] for index
                         in inspector.get_indexes(table, schema=self.schema) if index.get('name'))
        for name in names:
            # Имя индекса выводится из имени таблицы, поэтому подстановка даёт и читаемость —
            # сразу видно, чьим индексом он был.
            derived = (name.replace(table_name, retired, 1) if table_name in name
                       else f'{retired}_{name}')
            new_name = fit_identifier_length(derived)
            if new_name in taken:
                new_name = _retired_name(name, retired, taken)
            taken.add(new_name)
            try:
                with self.engine.begin() as conn:
                    conn.execute(text(f'ALTER INDEX {schema_prefix}{preparer.quote(name)} '
                                      f'RENAME TO {preparer.quote(new_name)}'))
            except DatabaseError as error:
                logger.warning("Could not rename index %s of the retired table %s: %s",
                               name, retired, error)

    def _ensure_merged_on_index(self, table_name: str) -> None:
        """
        Индекс по merged_on — по нему обработчики выбирают изменившееся за своё окно
        (`merged_on > last_run_at`). Только средствами SQLAlchemy, идемпотентно (checkfirst):
        таблицу уже создал dbmerge. Результат кэшируется на инстансе — рефлексия/checkfirst
        выполняются один раз на таблицу.
        """
        if table_name in self._indexed_tables:
            return
        tbl = Table(table_name, MetaData(), schema=self.schema, autoload_with=self.engine)
        if MERGED_ON_FIELD in tbl.c:
            ix_name = fit_identifier_length(f"ix_{table_name}_merged_on")
            create_index_if_absent(self.engine, Index(ix_name, tbl.c[MERGED_ON_FIELD]),
                                   table_name, self.schema)
        self._indexed_tables.add(table_name)

    @staticmethod
    def _scoped_delete_condition(table, temp_table, mapped_object_key: list[str]):
        """
        Ограничивает удаление строками тех групп (по object_key), что присутствуют в staging-таблице
        (temp_table). Какие именно строки внутри групп удалить (отсутствующие в источнике),
        dbmerge определяет по PK.

        Внешние колонки — целевой таблицы, значения групп берём подзапросом из temp_table:
          один столбец:   target.Ref_Key IN (SELECT Ref_Key FROM temp)
          несколько:      (target.Recorder, target.Recorder_Type) IN (SELECT Recorder, Recorder_Type FROM temp)
        """
        if len(mapped_object_key) == 1:
            col = mapped_object_key[0]
            return table.c[col].in_(select(temp_table.c[col]))

        target_cols = [table.c[col] for col in mapped_object_key]
        temp_cols = [temp_table.c[col] for col in mapped_object_key]
        return tuple_(*target_cols).in_(select(*temp_cols))
