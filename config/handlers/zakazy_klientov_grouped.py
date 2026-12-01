"""Витрина PostgreSQL по (Номер документа, Год, Артикул).

raw_changes находит изменившиеся Ref_Key. Затем changed_keys через два JOIN с документами
раскрывает их до всех Ref_Key затронутых групп. Регистр отбирается по Recorder до обогащения
и агрегации. Движения без документа образуют группу ('', 0) с месяцем 0001-01-01.

Прежние группы ищутся отдельно по Recorder_Keys и ограничивают удаление, но не попадают в
запрос данных. При изменении только номенклатуры прежний артикул не удаляется. Пересборка
заменяет месяцы целиком, в том числе месяцы, которые остались только в витрине.

Прямой запуск выполняет одну пересборку. Нужен ONECDC_DB_URL; ONECDC_DB_SCHEMA
задаёт схему источников, витрины и трекера.
"""

import logging
import os

from dbmerge import MartContext, MartHandler, MergeTracker, dbmerge
from sqlalchemy import create_engine, text, tuple_


DOCUMENTS_SQL = """documents AS NOT MATERIALIZED (
    SELECT "Ref_Key", "Number", "Date"
    FROM "{schema}"."Document_ZakazKlienta"
),
"""

RAW_CHANGES_SQL = """raw_changes AS (
    SELECT "Recorder" AS "Ref_Key", "Recorder_Type"
    FROM "{schema}"."AccumulationRegister_ZakazyKlientov"
    WHERE merged_on > :last_run_at
    UNION ALL
    SELECT "Ref_Key", 'Document_ЗаказКлиента' AS "Recorder_Type"
    FROM "{schema}"."Document_ZakazKlienta"
    WHERE merged_on > :last_run_at
    UNION ALL
    SELECT "Recorder" AS "Ref_Key", "Recorder_Type"
    FROM "{schema}"."AccumulationRegister_ZakazyKlientov"
    WHERE "Nomenklatura_Key" IN (
        SELECT "Ref_Key" FROM "{schema}"."Catalog_Nomenklatura"
        WHERE merged_on > :last_run_at
    )
),
"""

# Первый JOIN определяет затронутые группы, второй возвращает все ключи этих групп.
CHANGED_KEYS_SQL = """affected_groups AS (
    SELECT DISTINCT COALESCE(z."Number", '') AS "Number",
           COALESCE(EXTRACT(YEAR FROM z."Date")::int, 0) AS "Year"
    FROM raw_changes AS k
    LEFT JOIN documents AS z ON z."Ref_Key" = k."Ref_Key" AND k."Recorder_Type" = 'Document_ЗаказКлиента'
), changed_keys AS (
    SELECT DISTINCT z."Ref_Key"
    FROM affected_groups AS a
    INNER JOIN documents AS z
        ON z."Number" = a."Number" AND COALESCE(EXTRACT(YEAR FROM z."Date")::int, 0) = a."Year"
    UNION ALL
    -- NULL-номер группируется как '', но обычный JOIN оставляем по исходному Number.
    SELECT z."Ref_Key"
    FROM documents AS z
    WHERE z."Number" IS NULL AND COALESCE(EXTRACT(YEAR FROM z."Date")::int, 0) IN (
        SELECT "Year" FROM affected_groups WHERE "Number" = ''
    )
),
"""

INCREMENT_REGISTER_FILTER = """(
        "Recorder_Type" = 'Document_ЗаказКлиента'
        AND "Recorder" IN (SELECT "Ref_Key" FROM changed_keys)
    ) OR (
        ('', 0) IN (SELECT "Number", "Year" FROM affected_groups)
        AND ("Recorder_Type" <> 'Document_ЗаказКлиента'
             OR "Recorder" NOT IN (SELECT "Ref_Key" FROM documents))
    )"""

SOURCE_SQL = """register AS (
    SELECT "Recorder", "Recorder_Type", "Nomenklatura_Key", "Zakazano", "is_deleted_or_empty",
           "RecordType", merged_on
    FROM "{schema}"."AccumulationRegister_ZakazyKlientov"
    WHERE {register_filter}
), enriched AS (
SELECT
	COALESCE(z."Number",'') "Number",
	COALESCE(EXTRACT(YEAR FROM z."Date")::int, 0) "Year",
	COALESCE(n."Code",'') "Artikul",
	s."Zakazano" * (NOT s."is_deleted_or_empty")::int *  --обнулим значение для удаленных строк
		(CASE WHEN s."RecordType"='Receipt' THEN 1 ELSE -1 END) --проверим тип операции + или -
			"Zakazano",
	s."merged_on",
	COALESCE(date_trunc('month', z."Date")::date, DATE '0001-01-01') "Period",
	s."Recorder"
FROM register s
LEFT JOIN documents z ON z."Ref_Key" = s."Recorder" AND
	s."Recorder_Type"='Document_ЗаказКлиента'
LEFT JOIN "{schema}"."Catalog_Nomenklatura" n ON n."Ref_Key"=s."Nomenklatura_Key"
)
SELECT
	"Number",
	"Year",
	"Artikul",
	SUM("Zakazano") "Zakazano",
	--MAX, а не GROUP BY: зерно группы не меняется. Попади "Period" в ключ группировки, группа с
	--двумя месяцами разъехалась бы на две строки с одинаковым первичным ключом.
	MAX("Period") "Period",
	MAX("merged_on") "merged_on",
	array_agg(DISTINCT "Recorder" ORDER BY "Recorder") "Recorder_Keys"
FROM enriched
GROUP BY "Number","Year","Artikul"
"""

INCREMENT_SOURCE_SQL = 'WITH ' + DOCUMENTS_SQL + RAW_CHANGES_SQL + CHANGED_KEYS_SQL + SOURCE_SQL.replace(
    '{register_filter}', INCREMENT_REGISTER_FILTER)
REBUILD_SOURCE_SQL = 'WITH ' + DOCUMENTS_SQL + SOURCE_SQL.replace('{register_filter}', 'TRUE')

POSTGRES_DDL = """
CREATE TABLE IF NOT EXISTS "{schema}"."ZakazyKlientovGrouped" (
	"Number" varchar,
	"Year" int4,
	"Artikul" varchar,
	"Zakazano" numeric,
	"Period" date,
	"merged_on" timestamptz,
	"Recorder_Keys" uuid[],
	CONSTRAINT "ZakazyKlientovGrouped_pkey"
		PRIMARY KEY ("Number", "Year", "Artikul")
);

CREATE INDEX IF NOT EXISTS "ix_ZakazyKlientovGrouped_merged_on" ON
	"{schema}"."ZakazyKlientovGrouped" USING btree (merged_on);

-- GIN для поиска прежних групп по массиву ключей регистраторов (оператор &&).
-- Btree тут не работает: ищем не по значению массива, а по вхождению элемента.
CREATE INDEX IF NOT EXISTS "ix_ZakazyKlientovGrouped_Recorder_Keys" ON
	"{schema}"."ZakazyKlientovGrouped" USING gin ("Recorder_Keys");

-- Индексы для раскрытия затронутых групп до ключей документов.
CREATE INDEX IF NOT EXISTS "ix_Document_ZakazKlienta_Number" ON
	"{schema}"."Document_ZakazKlienta" USING btree ("Number");

CREATE INDEX IF NOT EXISTS "ix_Document_ZakazKlienta_Year_Number"
    ON "{schema}"."Document_ZakazKlienta"
       ((COALESCE(EXTRACT(YEAR FROM "Date")::int, 0)), (COALESCE("Number", '')));

-- Индекс по колонке соединения со справочником. Репликатор такие индексы не создаёт — он заводит
-- только merged_on, а что с чем соединяется, знает витрина, а не он.
CREATE INDEX IF NOT EXISTS "ix_AccumulationRegister_ZakazyKlientov_Nomenklatura_Key" ON
	"{schema}"."AccumulationRegister_ZakazyKlientov" USING btree ("Nomenklatura_Key");

-- Индекс по месяцу: по нему нарезана пересборка (см. rebuild ниже), блок = месяц.
CREATE INDEX IF NOT EXISTS "ix_ZakazyKlientovGrouped_Period" ON
	"{schema}"."ZakazyKlientovGrouped" USING btree ("Period");
"""


PREVIOUS_GROUPS_SQL = """
SELECT "Number", "Year" FROM "{schema}"."ZakazyKlientovGrouped"
 WHERE "Recorder_Keys" && ARRAY(
    SELECT "Ref_Key" FROM "{schema}"."Document_ZakazKlienta"
    WHERE merged_on > :last_run_at
 )
"""


# Месяцы, оставшиеся только в витрине, тоже пересобираем, чтобы убрать старые строки.
REBUILD_BLOCKS_SQL = """
SELECT COALESCE(date_trunc('month', z."Date")::date, DATE '0001-01-01') AS "Period"
FROM "{schema}"."AccumulationRegister_ZakazyKlientov" AS s
LEFT JOIN "{schema}"."Document_ZakazKlienta" AS z
    ON z."Ref_Key" = s."Recorder" AND s."Recorder_Type" = 'Document_ЗаказКлиента'
UNION
SELECT DISTINCT "Period" FROM "{schema}"."ZakazyKlientovGrouped"
ORDER BY 1
"""


class ZakazyKlientovGrouped(MartHandler):
    # Имена таблиц в целевой БД (транслит), а не имена объектов 1С — те же, что стоят в SQL выше:
    #   AccumulationRegister_ZakazyKlientov  ← РегистрНакопления.ЗаказыКлиентов
    #   Document_ZakazKlienta                ← Документ.ЗаказКлиента
    #   Catalog_Nomenklatura                 ← Справочник.Номенклатура
    # Читаются все три, поэтому все три и перечислены: по этому же списку считается верхняя
    # граница окна.
    sources = ["AccumulationRegister_ZakazyKlientov", "Document_ZakazKlienta", "Catalog_Nomenklatura"]

    def __init__(self, engine, *, tracker, schema=None, **lease_kwargs):
        super().__init__(engine, tracker=tracker, destination=(schema, "ZakazyKlientovGrouped"),
                         sources=[(schema, name) for name in self.sources], **lease_kwargs)

    def setup(self, context: MartContext) -> None:
        self.execute(context, POSTGRES_DDL.format(schema=context.destination[0] or 'public'))

    def rebuild(self, context: MartContext):
        """
        Пересобрать витрину по месяцам, применяя накопившиеся изменения между блоками.

        Блок заменяет данные всего месяца. При обычной обработке изменений пересчитываются
        только затронутые группы, поэтому она не заменяет полную сверку месяца.

        Если дата документа изменилась, группа может перейти в другой месяц. Изменения уже
        обработанных месяцев учитываются между блоками: прежние группы находятся по Recorder_Keys.
        """
        schema = context.destination[0] or 'public'
        source = REBUILD_SOURCE_SQL.format(schema=schema)
        for (period,) in self.query(context, REBUILD_BLOCKS_SQL.format(schema=schema)):
            label = period.strftime('%Y-%m')
            if context.rebuild_from and label <= context.rebuild_from:
                continue                  # этот месяц уже посчитан до перезапуска процесса

            with dbmerge(context.engine, tracker=context.tracker,
                         lease_handle=context.lease_handle, table_name="ZakazyKlientovGrouped", schema=context.destination[0],
                         source_query=source, delete_mode='delete') as merge:
                merge.exec(source_condition=merge.source_table.c["Period"] == period,
                           delete_condition=merge.table.c["Period"] == period)

            context.logger.info("Data Mart updated for %s", label)
            yield label

    def process_changes(self, context: MartContext) -> None:
        schema = context.destination[0] or 'public'
        source = text(INCREMENT_SOURCE_SQL.format(schema=schema)).bindparams(last_run_at=context.watermark)
        previous = text(PREVIOUS_GROUPS_SQL.format(schema=schema)).bindparams(last_run_at=context.watermark)

        with dbmerge(context.engine, tracker=context.tracker,
                         lease_handle=context.lease_handle, table_name="ZakazyKlientovGrouped", schema=context.destination[0],
                         source_query=source,
                     delete_mode='delete') as merge:
            target_key = tuple_(merge.table.c["Number"], merge.table.c["Year"])
            merge.exec(delete_condition=target_key.in_(previous))

        context.logger.info(
            f'Data Mart changes applied since {context.watermark}; '
            f'Next run will apply since {context.next_watermark}')


def main() -> None:
    logging.basicConfig(level=os.environ.get('ONECDC_LOG_LEVEL', 'INFO').strip().upper() or 'INFO')
    schema = os.environ.get('ONECDC_DB_SCHEMA')
    engine = create_engine(os.environ['ONECDC_DB_URL'], pool_pre_ping=True)
    try:
        with MergeTracker(engine, schema=schema) as tracker:
            mart = ZakazyKlientovGrouped(engine, tracker=tracker, schema=schema)
            if not mart.run_once(rebuild=True):
                logging.getLogger(__name__).warning('Пересборка запрошена, но не выполнена в этом процессе')
    finally:
        engine.dispose()


if __name__ == '__main__':
    main()
