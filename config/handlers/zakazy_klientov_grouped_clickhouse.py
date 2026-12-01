"""
Витрина ClickHouse по (Номер документа, Год, Артикул).

raw_changes находит изменившиеся Ref_Key. Затем changed_keys через два JOIN
с документами раскрывает их до всех Ref_Key затронутых групп. Регистр отбирается по Recorder
до обогащения и агрегации.
Движения без документа образуют группу ('', 0) с месяцем 1900-01-01.

Прежние группы ищутся отдельно по Recorder_Keys и ограничивают удаление, но не попадают в
запрос данных. При изменении только номенклатуры прежний артикул не удаляется.

Прямой запуск файла выполняет одну пересборку. Нужны ONECDC_DB_URL и ONECDC_CLICKHOUSE_URL;
ONECDC_DB_SCHEMA задаёт схему репликатора и трекера. ONECDC_CLICKHOUSE_SOURCE_DATABASE
(по умолчанию onecdc_pg) — база ClickHouse с движком PostgreSQL, читающая эту же схему.
"""

import logging
import os

from dbmerge import MartContext, MartHandler, MergeTracker, dbmerge
from sqlalchemy import Engine, create_engine, text, tuple_


DOCUMENTS_SQL = """documents AS (
    SELECT Ref_Key, Number, toNullable(Date) AS Date
    FROM `{source_database}`.`Document_ZakazKlienta`
),
"""

# Recorder в регистре — тот же GUID, что Ref_Key в документе. Тип нужен, чтобы не
# спутать регистраторов с одинаковым GUID, в том числе когда документ ещё не пришёл.
RAW_CHANGES_SQL = """raw_changes AS (
    SELECT Recorder AS Ref_Key, Recorder_Type
    FROM `{source_database}`.`AccumulationRegister_ZakazyKlientov`
    WHERE merged_on > :last_run_at
    UNION ALL
    SELECT Ref_Key, 'Document_ЗаказКлиента' AS Recorder_Type
    FROM `{source_database}`.`Document_ZakazKlienta`
    WHERE merged_on > :last_run_at
    UNION ALL
    SELECT Recorder AS Ref_Key, Recorder_Type
    FROM `{source_database}`.`AccumulationRegister_ZakazyKlientov`
    WHERE Nomenklatura_Key IN (
        SELECT Ref_Key FROM `{source_database}`.`Catalog_Nomenklatura`
        WHERE merged_on > :last_run_at
    )
),
"""

# 1. По изменившемуся Ref_Key находим номер и год документа.
# 2. По номеру и году находим Ref_Key всех документов группы.
CHANGED_KEYS_SQL = """affected_groups AS (
    SELECT DISTINCT coalesce(z.Number, '') AS Number,
           toInt32(coalesce(toYear(z.Date), 0)) AS Year
    FROM raw_changes AS k
    LEFT JOIN documents AS z ON z.Ref_Key = k.Ref_Key AND k.Recorder_Type = 'Document_ЗаказКлиента'
), changed_keys AS (
    SELECT DISTINCT z.Ref_Key AS Ref_Key
    FROM affected_groups AS a
    INNER JOIN documents AS z
        ON z.Number = a.Number AND toInt32(coalesce(toYear(z.Date), 0)) = a.Year
    UNION ALL
    -- NULL-номер тоже группируется как '', но обычный JOIN оставляем по исходной колонке Number.
    SELECT DISTINCT z.Ref_Key AS Ref_Key
    FROM documents AS z
    WHERE z.Number IS NULL AND toInt32(coalesce(toYear(z.Date), 0)) IN (
        SELECT Year FROM affected_groups WHERE Number = ''
    )
),
"""

# Обычные группы выбираются по ключу регистра. Для ('', 0) добавляем только движения,
# не связанные с заказом; документы с пустым номером и датой уже есть в changed_keys.
INCREMENT_REGISTER_FILTER = """(
        Recorder_Type = 'Document_ЗаказКлиента'
        AND Recorder IN (SELECT Ref_Key FROM changed_keys)
    ) OR (
        ('', toInt32(0)) IN (SELECT Number, Year FROM affected_groups)
        AND (Recorder_Type != 'Document_ЗаказКлиента'
             OR Recorder NOT IN (SELECT Ref_Key FROM documents))
    )"""

SOURCE_SQL = """register AS (
    SELECT Recorder, Recorder_Type, Nomenklatura_Key, Zakazano, is_deleted_or_empty, RecordType, merged_on
    FROM `{source_database}`.`AccumulationRegister_ZakazyKlientov`
    WHERE {register_filter}
), enriched AS (
    SELECT coalesce(z.Number, '') AS Number,
           toInt32(coalesce(toYear(z.Date), 0)) AS Year,
           coalesce(n.Code, '') AS Artikul,
           toDecimal64(s.Zakazano, 3) * if(s.is_deleted_or_empty, 0, 1) *
               if(s.RecordType = 'Receipt', 1, -1) AS Zakazano,
           s.merged_on AS merged_on,
           coalesce(makeDate32(toYear(z.Date), toMonth(z.Date), 1), toDate32('1900-01-01')) AS Period,
           s.Recorder AS Recorder
    FROM register AS s
    LEFT JOIN documents AS z ON z.Ref_Key = s.Recorder AND s.Recorder_Type = 'Document_ЗаказКлиента'
    LEFT JOIN `{source_database}`.`Catalog_Nomenklatura` AS n ON n.Ref_Key = s.Nomenklatura_Key
)
SELECT
	r.Number AS Number,
	r.Year AS Year,
	r.Artikul AS Artikul,
	sumOrNull(r.Zakazano) AS Zakazano,
	max(r.Period) AS Period,
	max(r.merged_on) AS merged_on,
	arraySort(groupUniqArray(r.Recorder)) AS Recorder_Keys
FROM enriched AS r
GROUP BY r.Number, r.Year, r.Artikul
"""

INCREMENT_SOURCE_SQL = 'WITH ' + DOCUMENTS_SQL + RAW_CHANGES_SQL + CHANGED_KEYS_SQL + SOURCE_SQL.replace(
    '{register_filter}', INCREMENT_REGISTER_FILTER)
REBUILD_SOURCE_SQL = 'WITH ' + DOCUMENTS_SQL + SOURCE_SQL.replace('{register_filter}', '1')

CLICKHOUSE_DDL = """
CREATE TABLE IF NOT EXISTS `{database}`.`ZakazyKlientovGrouped` (
	Number String,
	Year Int32,
	Artikul String,
	Zakazano Nullable(Decimal(18, 3)),
	Period Date32,
	merged_on DateTime64(6, 'UTC'),
	Recorder_Keys Array(UUID),
	-- Под поиск прежних групп (hasAny), как GIN в zakazy_klientov_grouped.py. Индекс пропуска
	-- данных не находит строки, а отбрасывает гранулы, в которых искомых GUID-ов заведомо нет.
	INDEX ix_Recorder_Keys Recorder_Keys TYPE bloom_filter GRANULARITY 1
)
ENGINE = ReplacingMergeTree
ORDER BY (Number, Year, Artikul)
"""


POSTGRES_SOURCE_INDEXES_SQL = """
CREATE INDEX IF NOT EXISTS "ix_Document_ZakazKlienta_Number"
    ON "{schema}"."Document_ZakazKlienta" ("Number");
CREATE INDEX IF NOT EXISTS "ix_Document_ZakazKlienta_Year_Number"
    ON "{schema}"."Document_ZakazKlienta"
       ((COALESCE(EXTRACT(YEAR FROM "Date")::int, 0)), (COALESCE("Number", '')));
CREATE INDEX IF NOT EXISTS "ix_AccumulationRegister_ZakazyKlientov_Nomenklatura_Key"
    ON "{schema}"."AccumulationRegister_ZakazyKlientov" ("Nomenklatura_Key");
"""


# Группы, которые изменившиеся документы давали раньше: только для delete_condition.
PREVIOUS_GROUPS_SQL = """
SELECT Number, Year FROM `{database}`.`ZakazyKlientovGrouped`
 WHERE hasAny(Recorder_Keys, (SELECT groupArray(Ref_Key)
                                FROM `{source_database}`.`Document_ZakazKlienta`
                               WHERE merged_on > :last_run_at))
"""


POSTGRES_MONTHS_SQL = """
SELECT DISTINCT COALESCE(date_trunc('month', z."Date")::date, DATE '1900-01-01')
FROM "{schema}"."AccumulationRegister_ZakazyKlientov" AS s
LEFT JOIN "{schema}"."Document_ZakazKlienta" AS z
    ON z."Ref_Key" = s."Recorder" AND s."Recorder_Type" = 'Document_ЗаказКлиента'
"""

CLICKHOUSE_MONTHS_SQL = "SELECT DISTINCT Period FROM `{database}`.`ZakazyKlientovGrouped`"


class ZakazyKlientovGroupedClickHouse(MartHandler):
    # Таблицы PostgreSQL, которые читает source_query.
    sources = ["AccumulationRegister_ZakazyKlientov", "Document_ZakazKlienta", "Catalog_Nomenklatura"]

    def __init__(self, engine: Engine, clickhouse: Engine, source_database: str,
                 database: str | None = None, *, tracker, schema=None, **lease_kwargs):
        """
        clickhouse — engine clickhousedb:// (драйвер clickhouse-connect) из runner_marts.py.
        source_database — база ClickHouse с движком PostgreSQL, которая смотрит на схему репликатора.
        database — база витрины в ClickHouse. Не задана — база из адреса подключения, а если
        её нет и там — default.
        """
        super().__init__(engine, tracker=tracker, destination=(schema, "ZakazyKlientovGroupedClickHouse"),
                         sources=[(schema, name) for name in self.sources], **lease_kwargs)
        self.clickhouse = clickhouse
        self.source_database = source_database
        self.database = database or clickhouse.url.database or 'default'

    def setup(self, context: MartContext) -> None:
        self.execute(context, POSTGRES_SOURCE_INDEXES_SQL.format(schema=context.destination[0] or 'public'))
        with self.clickhouse.begin() as conn:
            conn.execute(text(CLICKHOUSE_DDL.format(database=self.database)))

    def rebuild(self, context: MartContext):
        """
        Пересобрать витрину по месяцам, заменяя месяц целиком.

        Месяцы берутся и из источника, и из витрины: месяц, который из источника пропал, остался
        в витрине, и его блок должен её очистить. Источник и витрина на разных серверах, поэтому
        списки объединяются в Python.
        """
        months_sql = POSTGRES_MONTHS_SQL.format(schema=context.destination[0] or 'public')
        months = {period for (period,) in self.query(context, months_sql)}
        with self.clickhouse.connect() as conn:
            months |= {period for (period,) in
                       conn.execute(text(CLICKHOUSE_MONTHS_SQL.format(database=self.database)))}

        source = REBUILD_SOURCE_SQL.format(source_database=self.source_database)
        for period in sorted(months):
            label = period.strftime('%Y-%m')
            if context.rebuild_from and label <= context.rebuild_from:
                continue                  # этот месяц уже посчитан до перезапуска процесса

            with dbmerge(self.clickhouse, tracker=context.tracker,
                         lease_handle=context.lease_handle, table_name="ZakazyKlientovGrouped", schema=self.database,
                         source_query=source, delete_mode='delete') as merge:
                merge.exec(source_condition=merge.source_table.c["Period"] == period,
                           delete_condition=merge.table.c["Period"] == period)

            context.logger.info("Data Mart updated for %s", label)
            yield label

    def process_changes(self, context: MartContext) -> None:
        source = text(INCREMENT_SOURCE_SQL.format(source_database=self.source_database)).bindparams(
            last_run_at=context.watermark)
        previous_groups = text(PREVIOUS_GROUPS_SQL.format(
            database=self.database, source_database=self.source_database)).bindparams(last_run_at=context.watermark)

        with dbmerge(self.clickhouse, tracker=context.tracker,
                     lease_handle=context.lease_handle, table_name="ZakazyKlientovGrouped", schema=self.database,
                     source_query=source, delete_mode='delete') as merge:
            target_key = tuple_(merge.table.c["Number"], merge.table.c["Year"])
            merge.exec(delete_condition=target_key.in_(previous_groups))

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
                mart = ZakazyKlientovGroupedClickHouse(engine, clickhouse, source_database,
                                                     tracker=tracker, schema=schema)
                if not mart.run_once(rebuild=True):
                    logging.getLogger(__name__).warning('Пересборка запрошена, но не выполнена в этом процессе')
        finally:
            clickhouse.dispose()
    finally:
        engine.dispose()


if __name__ == '__main__':
    main()
