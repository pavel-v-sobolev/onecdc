"""
Ключи полной выгрузки и пометка строк, отсутствующих в прочитанной области.

Каждая страница добавляет первичные ключи в отдельную WAL-логируемую таблицу. После чтения
всех страниц по ней находятся отсутствующие строки. Сбор ключей необходим, потому
что порядок ссылок в 1С не совпадает с порядком GUID и диапазоны ключей не заменяют
список прочитанного.

Таблица tmpkeys_<yymmddHHMMSS>_<таблица>_<hex8> создаётся на один прогон и удаляется
при выходе из контекстного менеджера. После аварийного завершения она может остаться;
очистка определяет её возраст по метке времени в имени. Это обычная таблица, доступная
разным соединениям, в отличие от сессионной TEMPORARY-таблицы merge.
"""

import re
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import (Column, Index, MetaData, Table, and_, exists, func, insert, not_, or_,
                        select, text, tuple_, update)
from sqlalchemy.engine import Engine

from onecdc.common_functions import DB_NOW_WITH_TIMEZONE, truncate_to_bytes
from onecdc.logging_config import get_logger

logger = get_logger(__name__)

# Формат имени одноразовой таблицы: префикс без внутреннего подчёркивания, чтобы `tmp_...` и
# `tmpkeys_...` парсились одним разбором `<префикс>_<время>_<таблица>_<hex8>`.
KEYS_TABLE_PREFIX = 'tmpkeys_'
KEYS_TABLE_TIMESTAMP_FORMAT = '%y%m%d%H%M%S'

# Возраст таблицы ключей, после которого очистка считает её оставшейся от старого прогона.
# Владение не проверяется; этот порог должен превышать длительность активной выгрузки.
ORPHAN_KEYS_TABLE_HOURS = 24
# Столько же, сколько у dbmerge: 63 байта лимита Postgres минус запас на суффикс индекса.
MAX_KEYS_TABLE_NAME_LEN = 58
UNIQUE_ID_LENGTH = 8


def mark_orphaned_table_part(engine: Engine, part: Table, owner: Table,
                             link_columns: list[str], owner_key_columns: list[str],
                             started_at, mark_field: str, *, lease_handle=None) -> int:
    """
    Пометить строки табличной части с удалённым владельцем; вернуть число изменённых строк.

    FullLoadKeys собирает ключи самого объекта. Его табличные части поступают вложенными
    в entry и заменяются группой. Если владелец физически удалён в 1С, его entry больше
    не поступает, поэтому прежние строки табличной части требуют отдельной пометки.

    Отбор использует сохранённое состояние владельца. Благодаря этому следующий прогон
    завершит работу даже после сбоя между пометкой владельца и пометкой его частей. Так же
    обрабатываются строки, оставшиеся без владельца до появления этого механизма.

    Ресурсы здесь не обнуляются: это свойство регистров, которого нет у табличных частей.
    Пометка должна давать тот же результат, что и исключение строки при обычной замене набора.
    """
    merged_on = part.c['merged_on']
    owner_marked = select(*(owner.c[c] for c in owner_key_columns)).where(
        owner.c[mark_field].is_(True))
    link = (tuple_(*(part.c[c] for c in link_columns)) if len(link_columns) > 1
            else part.c[link_columns[0]])
    statement = (update(part)
                 .where(and_(
                     # Идемпотентность: повторный прогон не поднимает merged_on заново и не будит
                     # обработчиков впустую.
                     not_(part.c[mark_field].is_(True)),
                     # Тот же guard, что у владельца: строку, переписанную уже во время прогона,
                     # снимок трогать не вправе — изменения авторитетнее снимка.
                     or_(merged_on.is_(None), merged_on < started_at),
                     link.in_(owner_marked)))
                 .values(**{mark_field: True, 'merged_on': func.now()}))
    with engine.begin() as conn:
        return _execute_mark(conn, statement, lease_handle)


def _execute_mark(conn, statement, lease_handle):
    # Эти UPDATE идут мимо DBMerge. Проверка после ожидания блокировок должна
    # откатить всю пометку, даже если исходный предикат успел пропустить строки.
    if lease_handle is not None:
        statement = statement.where(lease_handle.sql_condition())
    count = conn.execute(statement).rowcount
    if lease_handle is not None:
        lease_handle.guard_progress(conn)
    return count


def drop_orphaned_keys_tables(engine: Engine, schema: str | None = None,
                              older_than_hours: int = ORPHAN_KEYS_TABLE_HOURS) -> list[str]:
    """
    Удалить таблицы ключей старше older_than_hours и вернуть их имена.

    Обрабатываются только обычные таблицы PostgreSQL с префиксом tmpkeys_ и распознаваемой
    меткой времени. Владение не проверяется: активная выгрузка длительнее порога также
    может потерять свою таблицу. По умолчанию порог — 24 часа.
    """
    if engine.dialect.name != 'postgresql':
        return []
    dropped = []
    with engine.begin() as conn:
        # Один уборщик на схему. Второй не должен ждать DDL первого и затем
        # работать с устаревшим списком pg_class.
        if not conn.scalar(text("SELECT pg_try_advisory_xact_lock("
                                "hashtext('onecdc.tmpkeys'), hashtext(coalesce(:schema, current_schema())))"),
                           {'schema': schema}):
            return []
        names = conn.execute(text("""
            SELECT n.nspname, c.relname
              FROM pg_class c
              JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = COALESCE(:schema, current_schema())
               AND c.relkind = 'r'
               AND starts_with(c.relname, :prefix)
             ORDER BY c.relname"""),
            {'schema': schema, 'prefix': KEYS_TABLE_PREFIX}).all()
        cutoff = conn.scalar(select(DB_NOW_WITH_TIMEZONE)) - timedelta(hours=older_than_hours)
        for namespace, name in names:
            match = re.fullmatch(r'tmpkeys_([0-9]{12})_.+_[0-9a-f]{8}', name)
            if not match or len(name.encode()) > MAX_KEYS_TABLE_NAME_LEN:
                continue
            try:
                created = datetime.strptime(match[1], KEYS_TABLE_TIMESTAMP_FORMAT).replace(tzinfo=timezone.utc)
            except ValueError:
                continue
            if created < cutoff:
                Table(name, MetaData(), schema=namespace).drop(conn, checkfirst=True)
                dropped.append(name)
    if dropped:
        logger.info("Dropped %s orphaned full load key tables older than %sh: %s",
                    len(dropped), older_than_hours, ', '.join(dropped))
    return dropped


class FullLoadKeys:
    """
    Таблица ключей одного прогона полной выгрузки: заполняется постранично, в конце по ней
    помечаются пропавшие строки. Контекстный менеджер — таблица удаляется при выходе, в том числе
    при ошибке.

    Ключ здесь — первичный ключ целевой таблицы (имена колонок уже транслитерированы). Уникальность
    не объявляется: страницы, которые листаются через $skip, при параллельных вставках в 1С могут
    выдать одну запись дважды, и падать из-за этого прогону незачем. Индекс по ключу нужен для
    анти-join в mark_missing.
    """

    def __init__(self, engine: Engine, target_table_name: str, key_columns: dict,
                 schema: str | None = None):
        self.engine = engine
        self.schema = schema
        self.key_columns = key_columns
        self.collected = 0
        self.table = Table(self._make_name(target_table_name), MetaData(),
                           *(Column(name, type_) for name, type_ in key_columns.items()),
                           schema=schema)
        self._index = Index(f'ix_{self.table.name}', *(self.table.c[c] for c in key_columns))

    @property
    def name(self) -> str:
        return self.table.name

    def _make_name(self, target_table_name: str) -> str:
        """`tmpkeys_<время>_<таблица>_<hex8>`; усекается только часть с именем таблицы, всё
        остальное остаётся целым и разбираемым."""
        with self.engine.connect() as conn:
            # Часы БД, а не процесса: имя сравнивают со строками в базе и с таблицами других
            # процессов, а общие часы у всех — только базы.
            now = conn.scalar(select(DB_NOW_WITH_TIMEZONE))
            if self.engine.dialect.name == 'postgresql':
                now = now.astimezone(timezone.utc)
                self._server_start = conn.scalar(select(func.pg_postmaster_start_time()))
        prefix = f'{KEYS_TABLE_PREFIX}{now.strftime(KEYS_TABLE_TIMESTAMP_FORMAT)}_'
        suffix = f'_{uuid.uuid4().hex[:UNIQUE_ID_LENGTH]}'
        budget = MAX_KEYS_TABLE_NAME_LEN - len(prefix) - len(suffix)
        return prefix + truncate_to_bytes(target_table_name, budget) + suffix

    def __enter__(self) -> "FullLoadKeys":
        # Индекс объявлен на таблице, поэтому создаётся вместе с ней одним create().
        self.table.create(self.engine, checkfirst=False)
        logger.debug("Full load keys table %s created", self.table.name)
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.drop()

    def drop(self) -> None:
        self.table.drop(self.engine, checkfirst=True)
        logger.debug("Full load keys table %s dropped", self.table.name)

    def add(self, rows: list[dict]) -> None:
        """Ключи одной страницы. Пусто — ничего не делаем: пустой INSERT SQLAlchemy не примет."""
        if not rows:
            return
        with self.engine.begin() as conn:
            conn.execute(insert(self.table), rows)
        self.collected += len(rows)

    def _check_keys(self, conn):
        # Не допускаем TRUNCATE/DELETE между сверкой и анти-join, даже при READ COMMITTED.
        if conn.dialect.name == 'postgresql':
            name = conn.dialect.identifier_preparer.format_table(self.table)
            conn.execute(text(f'LOCK TABLE {name} IN SHARE MODE'))
            if conn.scalar(select(func.pg_postmaster_start_time())) != self._server_start:
                raise RuntimeError('PostgreSQL restarted during full load')
        actual = conn.scalar(select(func.count()).select_from(self.table))
        if actual != self.collected:
            raise RuntimeError(f'Incomplete full load keys: expected {self.collected}, found {actual}')

    def _not_seen(self, target: Table):
        """«Строки нет среди увиденных» — анти-join по ключу."""
        return not_(exists().where(and_(*(self.table.c[c] == target.c[c] for c in self.key_columns))))

    @staticmethod
    def _older_than_run(target: Table, started_at):
        """«Строку не переписывали с момента старта прогона» — тот же guard, что у самой выгрузки
        (DBWriter._not_touched_since), включая ветку NULL: строка из времён, когда колонки
        merged_on ещё не было, заведомо старше любого прогона. Без этой ветки такую строку не
        пометила бы никакая выгрузка — NULL не меньше и не больше отметки."""
        merged_on = target.c['merged_on']
        return or_(merged_on.is_(None), merged_on < started_at)

    def missing_rows(self, target: Table, started_at, mark_field: str,
                     scope=None) -> list[dict]:
        """
        Ключи строк-кандидатов на пометку: не встретились в прогоне, ещё не помечены и не переписаны
        после старта прогона (тот же guard по merged_on, что и у самой выгрузки, — строку, которую
        изменения переписали уже во время прогона, снимок трогать не вправе).

        scope — необязательное условие «строка входит в то, что прогон вообще читал». Нужно
        выгрузке за период: она видела только своё окно, и без такого ограничения кандидатом
        оказалась бы вся остальная таблица. См. Replicator._marking_scope.
        """
        query = (select(*(target.c[c] for c in self.key_columns))
                 .where(and_(*self._conditions(target, started_at, mark_field, scope))))
        with self.engine.connect() as conn:
            self._check_keys(conn)
            return [dict(row) for row in conn.execute(query).mappings()]

    def _conditions(self, target: Table, started_at, mark_field: str, scope) -> list:
        """Условия отбора кандидатов — одни и те же у missing_rows и mark_missing: разойдись они,
        показанный список и то, что реально помечается, описывали бы разные множества."""
        conditions = [self._older_than_run(target, started_at),
                      not_(target.c[mark_field].is_(True)),
                      self._not_seen(target)]
        if scope is not None:
            conditions.append(scope)
        return conditions

    def mark_missing(self, target: Table, started_at, mark_field: str,
                      reset_values: dict | None = None, scope=None, *, lease_handle=None) -> int:
        """
        Помечает строки-кандидаты (см. missing_rows) и поднимает им merged_on.

        Именно пометка, а не удаление: обработчик замечает изменения только по merged_on, и
        физически удалённая строка не оставила бы витрине ни следа. Числовые ресурсы регистра
        гасятся в NULL (reset_values) — иначе «переехавшая» строка продолжила бы попадать в SUM.
        """
        values = {mark_field: True, 'merged_on': func.now(), **(reset_values or {})}
        statement = (update(target)
                     .where(and_(*self._conditions(target, started_at, mark_field, scope)))
                     .values(**values))
        with self.engine.begin() as conn:
            self._check_keys(conn)
            return _execute_mark(conn, statement, lease_handle)
