"""
Витрина строк регистра «Заказы клиентов» в ClickHouse: тот же расчёт, что в zakazy_klientov.py,
но результат записывается в ClickHouse.

Репликатор по-прежнему пишет в PostgreSQL. ClickHouse выполняет source_query сам, читая исходные
таблицы через базу с движком PostgreSQL: данные идут с сервера на сервер, минуя Python.
Такую базу один раз создаёт администратор ClickHouse. Пароль PostgreSQL хранится в именованной
коллекции ClickHouse и в SHOW CREATE не виден; onecdc его не знает:

    CREATE NAMED COLLECTION onecdc_pg AS
        host = 'pg-host', port = 5432, database = 'dwh', schema = 'onecdc',
        user = 'clickhouse_reader', password = '...';
    CREATE DATABASE onecdc_pg ENGINE = PostgreSQL(onecdc_pg);

schema — схема репликатора (ONECDC_DB_SCHEMA). Пользователю нужно право SELECT на её таблицы.
Пояс времени сессии PostgreSQL должен совпадать с поясом сервера ClickHouse:
timestamptz приходит в ClickHouse без пояса, и окно merged_on > last_run_at сравнивается в нём.

В остальном обработчик повторяет zakazy_klientov.py:

1) Источник — SELECT в диалекте ClickHouse. Условие окна то же: UNION ALL по merged_on каждого
   источника. Соединения и IN с подзапросом выполняются в ClickHouse, а не в PostgreSQL.

2) Подключение к ClickHouse передаётся в конструктор: MartHandler получает PostgreSQL engine для чтения источников
   (context.engine). Адрес и пароль ClickHouse в этом файле не пишутся: engine создаёт runner_marts.py
   из переменной окружения.

3) Витрина — ReplacingMergeTree. Изменённая строка записывается новой версией, а прежняя исчезает
   при фоновом слиянии кусков, поэтому читать витрину нужно с FINAL. Ключ merge dbmerge берёт из
   ORDER BY таблицы: по нему же ReplacingMergeTree схлопывает версии.
"""

from sqlalchemy import Engine, and_, select, text, tuple_, union_all
from dbmerge import MartContext, MartHandler, dbmerge

from .zakazy_klientov import rebuild_blocks_sql


def source_query(source_database: str) -> str:
    return f"""
SELECT
	s.Recorder AS Recorder,
	s.Recorder_Type AS Recorder_Type,
	s.LineNumber AS LineNumber,
	s.Period AS Period,
	toDecimal64(s.Zakazano, 3) * if(s.is_deleted_or_empty, 0, 1) *
		if(s.RecordType = 'Receipt', 1, -1) AS Zakazano,
	n.Code AS Artikul,
	s.merged_on AS merged_on,
	n.merged_on AS Nomenklatura_merged_on,
	s.is_deleted_or_empty AS is_deleted_or_empty
FROM `{source_database}`.`AccumulationRegister_ZakazyKlientov` AS s
LEFT JOIN (
	SELECT Ref_Key, toNullable(Code) AS Code, toNullable(merged_on) AS merged_on
	FROM `{source_database}`.`Catalog_Nomenklatura`
) AS n ON n.Ref_Key = s.Nomenklatura_Key
"""


def clickhouse_ddl(database: str) -> str:
    """
    Таблица витрины в ClickHouse.

    Количество в 1С — Число(15, 3). Не Nullable только ключ, merged_on и флаг: их репликатор заполняет
    всегда, и NULL здесь означал бы ошибку в источнике. dbmerge откажется его загружать, а не запишет
    1970-01-01 или false. Period бывает пуст: так выглядит запись о пустом наборе движений
    (README_DB.md, раздел про is_deleted_or_empty).
    """
    return f"""
CREATE TABLE IF NOT EXISTS `{database}`.`ZakazyKlientov` (
	Recorder UUID,
	Recorder_Type String,
	LineNumber Int64,
	Period Nullable(DateTime),
	Zakazano Nullable(Decimal(15, 3)),
	Artikul Nullable(String),
	merged_on DateTime64(6, 'UTC'),
	Nomenklatura_merged_on Nullable(DateTime64(6, 'UTC')),
	is_deleted_or_empty Bool
)
ENGINE = ReplacingMergeTree
ORDER BY (Recorder, Recorder_Type, LineNumber)
"""


class ZakazyKlientovClickHouse(MartHandler):
    # Таблицы PostgreSQL, которые читает source_query.
    sources = ["AccumulationRegister_ZakazyKlientov", "Catalog_Nomenklatura"]

    def __init__(self, engine: Engine, clickhouse: Engine, source_database: str,
                 database: str | None = None, *, tracker, schema=None, **lease_kwargs):
        """
        clickhouse — engine clickhousedb:// (драйвер clickhouse-connect) из runner_marts.py.
        source_database — база ClickHouse с движком PostgreSQL, которая смотрит на схему репликатора.
        database — база витрины в ClickHouse. Не задана — база из адреса подключения, а если
        её нет и там — default.
        """
        super().__init__(engine, tracker=tracker, destination=(schema, "ZakazyKlientovClickHouse"),
                         sources=[(schema, name) for name in self.sources], **lease_kwargs)
        self.clickhouse = clickhouse
        self.source_database = source_database
        self.database = database or clickhouse.url.database or 'default'

    def setup(self, context: MartContext) -> None:
        with self.clickhouse.begin() as conn:
            conn.execute(text(clickhouse_ddl(self.database)))

    def rebuild(self, context: MartContext):
        """Пересобрать витрину по месяцам, как в zakazy_klientov.py: удалять здесь нечего."""
        for label, begin, end in self.query(context, rebuild_blocks_sql(context)):
            if context.rebuild_from and label <= context.rebuild_from:
                continue                      # этот месяц уже посчитан до перезапуска процесса

            with dbmerge(self.clickhouse, tracker=context.tracker,
                         lease_handle=context.lease_handle, table_name="ZakazyKlientov", schema=self.database,
                         source_query=source_query(self.source_database)) as merge:
                period = merge.source_table.c["Period"]
                # Пустые наборы регистра тоже представлены строками: Period у них NULL.
                # Отдельная метка сортируется до месяцев и поддерживает resume.
                condition = (period.is_(None) if label == '0000-00' else
                             and_(period >= begin, period < end))
                merge.exec(source_condition=condition)

            context.logger.info("Data Mart updated for %s", label)
            yield label

    def process_changes(self, context: MartContext) -> None:
        with dbmerge(self.clickhouse, tracker=context.tracker,
                         lease_handle=context.lease_handle, table_name="ZakazyKlientov", schema=self.database,
                     source_query=source_query(self.source_database)) as merge:

            # Одна ветка на каждый источник, как в PostgreSQL-варианте.
            names = ("Recorder", "Recorder_Type", "LineNumber")
            changed = merge.source_table.alias('changed')
            row_key = tuple(changed.c[name] for name in names)

            changed_by_register = select(*row_key).where(
                changed.c["merged_on"] > context.watermark)
            changed_by_nomenklatura = select(*row_key).where(
                changed.c["Nomenklatura_merged_on"] > context.watermark)

            merge.exec(source_condition=tuple_(*(merge.source_table.c[name] for name in names)).in_(
                union_all(changed_by_register, changed_by_nomenklatura)))

        context.logger.info(
            f'Data Mart changes applied since {context.watermark}; '
            f'Next run will apply since {context.next_watermark}')
