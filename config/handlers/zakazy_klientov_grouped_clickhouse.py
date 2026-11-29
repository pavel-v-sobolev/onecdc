"""
Витрина-агрегат по (Номер документа, Год, Артикул) в ClickHouse: пересчёт групп из
zakazy_klientov_grouped.py с записью в ClickHouse. Почему пересчитывается группа целиком, зачем
два запроса и откуда заглушки в ключе группы, объяснено там. Как ClickHouse читает
таблицы PostgreSQL и откуда берётся база onecdc_pg — в zakazy_klientov_clickhouse.py.
Здесь описано то, что ClickHouse меняет в пересчёте групп.

1) Группы для пересчёта находит один запрос в ClickHouse. Текущие группы изменившихся строк
   (CURRENT) он берёт из построчного запроса, прежние группы (PREVIOUS) — из самой
   витрины: в её массивах Recorder_Keys ищутся документы, изменившиеся за окно.

2) Массив Nomenklatura_Keys не нужен. Ключ группы (Number, Year) берётся только из документа:
   изменение номенклатуры меняет Artikul внутри той же группы, и эту группу находит CURRENT.
   Прежняя группа нужна, только когда меняется сам ключ группы, а он меняется вместе с документом.
   Поэтому и в PREVIOUS ищутся только документы, а не регистраторы изменившихся движений.

3) Заглушка месяца для документа, который ещё не поступил, — 1900-01-01, а не 0001-01-01: тип Date32
   в ClickHouse начинается с 1900 года.
"""

from sqlalchemy import Engine, text, tuple_
from dbmerge import MartContext, MartHandler, dbmerge

from .zakazy_klientov_grouped import rows_query as postgres_rows_query


def rows_query(source_database: str) -> str:
    return f"""
SELECT
	coalesce(z.Number, '') AS Number,
	toInt32(coalesce(toYear(z.Date), 0)) AS Year,
	coalesce(n.Code, '') AS Artikul,
	toDecimal64(s.Zakazano, 3) * if(s.is_deleted_or_empty, 0, 1) *
		if(s.RecordType = 'Receipt', 1, -1) AS Zakazano,
	s.merged_on AS merged_on,
	z.merged_on AS ZakazKlienta_merged_on,
	n.merged_on AS Nomenklatura_merged_on,
	coalesce(makeDate32(toYear(z.Date), toMonth(z.Date), 1), toDate32('1900-01-01')) AS Period,
	s.Recorder AS Recorder
FROM `{source_database}`.`AccumulationRegister_ZakazyKlientov` AS s
LEFT JOIN (
	SELECT Ref_Key, Number, toNullable(Date) AS Date, toNullable(merged_on) AS merged_on
	FROM `{source_database}`.`Document_ZakazKlienta`
) AS z ON z.Ref_Key = s.Recorder AND s.Recorder_Type = 'Document_ЗаказКлиента'
LEFT JOIN (
	SELECT Ref_Key, Code, toNullable(merged_on) AS merged_on
	FROM `{source_database}`.`Catalog_Nomenklatura`
) AS n ON n.Ref_Key = s.Nomenklatura_Key
"""


def source_query(source_database: str) -> str:
    return f"""
SELECT
	r.Number AS Number,
	r.Year AS Year,
	r.Artikul AS Artikul,
	sumOrNull(r.Zakazano) AS Zakazano,
	max(r.Period) AS Period,
	max(r.merged_on) AS merged_on,
	arraySort(groupUniqArray(r.Recorder)) AS Recorder_Keys
FROM ({rows_query(source_database)}) AS r
GROUP BY r.Number, r.Year, r.Artikul
"""


def clickhouse_ddl(database: str) -> str:
    """Таблица витрины в ClickHouse."""
    return f"""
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


def groups_to_handle_sql(database: str, source_database: str) -> str:
    """
    Группы, которые надо пересчитать за окно (:last_run_at — конец прошлого прогона), запросом
    в ClickHouse: PREVIOUS — что изменившиеся документы давали раньше, CURRENT — что дают сейчас.

    PREVIOUS читает витрину без FINAL: старая версия строки может добавить лишнюю группу,
    но она просто пересчитается заново.
    """
    return f"""
SELECT DISTINCT Number, Year FROM (
SELECT Number, Year FROM `{database}`.`ZakazyKlientovGrouped`
 WHERE hasAny(Recorder_Keys, (SELECT groupArray(Ref_Key)
                                FROM `{source_database}`.`Document_ZakazKlienta`
                               WHERE merged_on > :last_run_at))
UNION ALL
SELECT Number, Year FROM ({rows_query(source_database)}) AS source_rows
 WHERE merged_on > :last_run_at
UNION ALL
SELECT Number, Year FROM ({rows_query(source_database)}) AS source_rows
 WHERE ZakazKlienta_merged_on > :last_run_at
UNION ALL
SELECT Number, Year FROM ({rows_query(source_database)}) AS source_rows
 WHERE Nomenklatura_merged_on > :last_run_at
) AS affected_groups
"""


def postgres_months_sql(context: MartContext) -> str:
    return f"""SELECT DISTINCT CASE WHEN "Year" = 0 THEN DATE '1900-01-01' ELSE "Period" END
FROM ({postgres_rows_query(context.destination[0])}) AS source_rows"""


def clickhouse_months_sql(database: str) -> str:
    return f"SELECT DISTINCT Period FROM `{database}`.`ZakazyKlientovGrouped`"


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
        with self.clickhouse.begin() as conn:
            conn.execute(text(clickhouse_ddl(self.database)))

    def rebuild(self, context: MartContext):
        """
        Пересобрать витрину по месяцам, заменяя месяц целиком.

        Месяцы берутся и из источника, и из витрины: месяц, который из источника пропал, остался
        в витрине, и его блок должен её очистить. Источник и витрина на разных серверах, поэтому
        списки объединяются в Python.
        """
        months = {period for (period,) in self.query(context, postgres_months_sql(context))}
        with self.clickhouse.connect() as conn:
            months |= {period for (period,) in
                       conn.execute(text(clickhouse_months_sql(self.database)))}

        for period in sorted(months):
            label = period.strftime('%Y-%m')
            if context.rebuild_from and label <= context.rebuild_from:
                continue                  # этот месяц уже посчитан до перезапуска процесса

            with dbmerge(self.clickhouse, tracker=context.tracker,
                         lease_handle=context.lease_handle, table_name="ZakazyKlientovGrouped", schema=self.database,
                         source_query=source_query(self.source_database), delete_mode='delete') as merge:
                merge.exec(source_condition=merge.source_table.c["Period"] == period,
                           delete_condition=merge.table.c["Period"] == period)

            context.logger.info("Data Mart updated for %s", label)
            yield label

    def process_changes(self, context: MartContext) -> None:
        # Не оставляем чтение PostgreSQL фоновой мутации DELETE в ClickHouse.
        # Снимаем ключи один раз и используем тот же набор при загрузке и удалении.
        with self.clickhouse.connect() as conn:
            groups = [(number, year) for number, year in conn.execute(
                text(groups_to_handle_sql(self.database, self.source_database)),
                {'last_run_at': context.watermark})]
        if not groups:
            return

        with dbmerge(self.clickhouse, tracker=context.tracker,
                         lease_handle=context.lease_handle, table_name="ZakazyKlientovGrouped", schema=self.database,
                     source_query=source_query(self.source_database), delete_mode='delete') as merge:
            source_key = tuple_(merge.source_table.c["Number"], merge.source_table.c["Year"])
            target_key = tuple_(merge.table.c["Number"], merge.table.c["Year"])

            merge.exec(source_condition=source_key.in_(groups),
                       delete_condition=target_key.in_(groups))

        context.logger.info(
            f'Data Mart changes applied since {context.watermark}; '
            f'Next run will apply since {context.next_watermark}')
