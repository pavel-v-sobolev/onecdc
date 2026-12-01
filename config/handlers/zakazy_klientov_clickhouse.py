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

2) Общий runner передаёт подключения в конструктор. При прямом запуске файл создаёт их из
   ONECDC_DB_URL и ONECDC_CLICKHOUSE_URL и выполняет одну пересборку. ONECDC_DB_SCHEMA задаёт
   схему источников и трекера, ONECDC_CLICKHOUSE_SOURCE_DATABASE — базу-источник (onecdc_pg).

3) Витрина — ReplacingMergeTree. Изменённая строка записывается новой версией, а прежняя исчезает
   при фоновом слиянии кусков, поэтому читать витрину нужно с FINAL. Ключ merge dbmerge берёт из
   ORDER BY таблицы: по нему же ReplacingMergeTree схлопывает версии.
"""

import logging
import os

from dbmerge import MartContext, MartHandler, MergeTracker, dbmerge
from sqlalchemy import Engine, and_, create_engine, text


REBUILD_SOURCE_SQL = """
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


INCREMENT_SOURCE_SQL = 'WITH source_rows AS (' + REBUILD_SOURCE_SQL + """)
SELECT * FROM source_rows
WHERE (Recorder, Recorder_Type, LineNumber) IN (
    SELECT Recorder, Recorder_Type, LineNumber FROM source_rows
    WHERE merged_on > :last_run_at
    UNION ALL
    SELECT Recorder, Recorder_Type, LineNumber FROM source_rows
    WHERE Nomenklatura_merged_on > :last_run_at
)
"""


# Period бывает NULL у записи о пустом наборе движений.
CLICKHOUSE_DDL = """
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



REBUILD_BLOCKS_SQL = """
SELECT DISTINCT to_char(date_trunc('month', "Period"), 'YYYY-MM') AS label,
       date_trunc('month', "Period")::date AS begins,
       (date_trunc('month', "Period") + interval '1 month')::date AS ends
  FROM "{schema}"."AccumulationRegister_ZakazyKlientov"
 WHERE "Period" IS NOT NULL
UNION ALL
SELECT '0000-00' AS label, NULL::date AS begins, NULL::date AS ends
 WHERE EXISTS (SELECT 1 FROM "{schema}"."AccumulationRegister_ZakazyKlientov"
                WHERE "Period" IS NULL)
 ORDER BY label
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
            conn.execute(text(CLICKHOUSE_DDL.format(database=self.database)))

    def rebuild(self, context: MartContext):
        """Пересобрать витрину по месяцам, как в zakazy_klientov.py: удалять здесь нечего."""
        blocks = REBUILD_BLOCKS_SQL.format(schema=context.destination[0] or 'public')
        source = REBUILD_SOURCE_SQL.format(source_database=self.source_database)
        for label, begin, end in self.query(context, blocks):
            if context.rebuild_from and label <= context.rebuild_from:
                continue                      # этот месяц уже посчитан до перезапуска процесса

            with dbmerge(self.clickhouse, tracker=context.tracker,
                         lease_handle=context.lease_handle, table_name="ZakazyKlientov", schema=self.database,
                          source_query=source) as merge:
                period = merge.source_table.c["Period"]
                # Пустые наборы регистра тоже представлены строками: Period у них NULL.
                # Отдельная метка сортируется до месяцев и поддерживает resume.
                condition = (period.is_(None) if label == '0000-00' else
                             and_(period >= begin, period < end))
                merge.exec(source_condition=condition)

            context.logger.info("Data Mart updated for %s", label)
            yield label

    def process_changes(self, context: MartContext) -> None:
        source = text(INCREMENT_SOURCE_SQL.format(source_database=self.source_database)).bindparams(
            last_run_at=context.watermark)
        with dbmerge(self.clickhouse, tracker=context.tracker,
                         lease_handle=context.lease_handle, table_name="ZakazyKlientov", schema=self.database,
                     source_query=source) as merge:
            merge.exec()

        context.logger.info(
            f'Data Mart changes applied since {context.watermark}; '
            f'Next run will apply since {context.next_watermark}')


def main() -> None:
    logging.basicConfig(level=os.environ.get('ONECDC_LOG_LEVEL', 'INFO').strip().upper() or 'INFO')
    schema = os.environ.get('ONECDC_DB_SCHEMA')
    source_database = os.environ.get('ONECDC_CLICKHOUSE_SOURCE_DATABASE', 'onecdc_pg')
    pg_url = os.environ['ONECDC_DB_URL']
    ch_url = os.environ['ONECDC_CLICKHOUSE_URL']
    engine = create_engine(pg_url, pool_pre_ping=True)
    try:
        clickhouse = create_engine(ch_url, pool_pre_ping=True)
        try:
            with MergeTracker(engine, schema=schema) as tracker:
                mart = ZakazyKlientovClickHouse(engine, clickhouse, source_database, tracker=tracker, schema=schema)
                if not mart.run_once(rebuild=True):
                    logging.getLogger(__name__).warning('Пересборка запрошена, но не выполнена в этом процессе')
        finally:
            clickhouse.dispose()
    finally:
        engine.dispose()


if __name__ == '__main__':
    main()
