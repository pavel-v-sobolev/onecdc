"""
Витрина строк регистра «Заказы клиентов» с артикулами из справочника номенклатуры.

Обработчик запускается при изменении регистра или номенклатуры в целевой БД и получает
окно прогресса (context.watermark, context.next_watermark]. Для пересчёта выбираются все
видимые строки правее context.watermark, в том числе те, что могут обработаться повторно.

Объекты 1С загружаются независимо: номенклатура может поступить позже движений регистра.
Поэтому запрос содержит отдельную колонку merged_on для каждого источника.
Пересчитываются строки, у которых обновился хотя бы один источник. Если проверять только
merged_on регистра, поздняя загрузка номенклатуры не вызовет пересчёта, и артикул останется NULL.

Прямой запуск выполняет одну пересборку. Нужен ONECDC_DB_URL; ONECDC_DB_SCHEMA
задаёт схему источников, витрины и трекера.
"""

import logging
import os

from dbmerge import MartContext, MartHandler, MergeTracker, dbmerge
from sqlalchemy import and_, create_engine, text


REBUILD_SOURCE_SQL = """
SELECT
	s."Recorder",
	s."Recorder_Type",
	s."LineNumber",
	s."Period",
	s."Zakazano" * (NOT s."is_deleted_or_empty")::int * --обнулим значение для удаленных строк
		(CASE WHEN s."RecordType"='Receipt' THEN 1 ELSE -1 END) --проверим тип операции + или -
    		"Zakazano",
	n."Code" "Artikul",
	s."merged_on",
	n."merged_on" "Nomenklatura_merged_on",
	s."is_deleted_or_empty"
FROM "{schema}"."AccumulationRegister_ZakazyKlientov" s
LEFT JOIN "{schema}"."Catalog_Nomenklatura" n ON n."Ref_Key"=s."Nomenklatura_Key"
"""


# Каждая ветка фильтрует по merged_on одной таблицы, не по OR поверх JOIN.
INCREMENT_SOURCE_SQL = 'WITH source_rows AS NOT MATERIALIZED (' + REBUILD_SOURCE_SQL + """)
SELECT * FROM source_rows
WHERE ("Recorder", "Recorder_Type", "LineNumber") IN (
    SELECT "Recorder", "Recorder_Type", "LineNumber" FROM source_rows
    WHERE merged_on > :last_run_at
    UNION ALL
    SELECT "Recorder", "Recorder_Type", "LineNumber" FROM source_rows
    WHERE "Nomenklatura_merged_on" > :last_run_at
)
"""


POSTGRES_DDL = """
CREATE TABLE IF NOT EXISTS "{schema}"."ZakazyKlientov" (
	"Recorder" uuid,
	"Recorder_Type" varchar,
	"LineNumber" int8,
	"Period" timestamp,
	"Zakazano" numeric,
	"Artikul" varchar,
	"merged_on" timestamptz,
	"Nomenklatura_merged_on" timestamptz,
	"is_deleted_or_empty" boolean,
	CONSTRAINT "ZakazyKlientov_pkey"
		PRIMARY KEY ("Recorder", "Recorder_Type", "LineNumber")
);

-- Индекс по merged_on нужен не этой витрине, а той, что может строиться поверх неё: её обработчик
-- будет спрашивать «что здесь изменилось». Индекса по Nomenklatura_merged_on нет намеренно: он
-- существовал ради SELECT max(...) из самой витрины, а границу теперь приносит context.
CREATE INDEX IF NOT EXISTS "ix_ZakazyKlientov_merged_on" ON
	"{schema}"."ZakazyKlientov" USING btree (merged_on);

-- Индекс по колонке соединения со справочником: без него ветка UNION ALL, которую ведёт свежая
-- номенклатура, дотягивается до регистра полным сканом. Репликатор такие индексы не создаёт — он
-- заводит только merged_on, а что с чем соединяется, знает витрина, а не он.
CREATE INDEX IF NOT EXISTS "ix_AccumulationRegister_ZakazyKlientov_Nomenklatura_Key" ON
	"{schema}"."AccumulationRegister_ZakazyKlientov" USING btree ("Nomenklatura_Key");

-- Индекс по периоду: по нему нарезана пересборка (см. rebuild ниже), блок = месяц.
CREATE INDEX IF NOT EXISTS "ix_AccumulationRegister_ZakazyKlientov_Period" ON
	"{schema}"."AccumulationRegister_ZakazyKlientov" USING btree ("Period");
"""


# Метки YYYY-MM сортируются хронологически и позволяют возобновить пересборку.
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


class ZakazyKlientov(MartHandler):
    # Имена таблиц в целевой БД (транслит), а не имена объектов 1С — те же, что стоят в SQL ниже:
    #   AccumulationRegister_ZakazyKlientov  ← РегистрНакопления.ЗаказыКлиентов
    #   Catalog_Nomenklatura                 ← Справочник.Номенклатура
    # Читаются обе, поэтому обе и перечислены: по этому же списку считается верхняя граница окна
    # (незавершённый merge любой из них прижимает границу к своему старту).
    sources = ["AccumulationRegister_ZakazyKlientov", "Catalog_Nomenklatura"]

    def __init__(self, engine, *, tracker, schema=None, **lease_kwargs):
        super().__init__(engine, tracker=tracker, destination=(schema, "ZakazyKlientov"),
                         sources=[(schema, name) for name in self.sources], **lease_kwargs)

    def setup(self, context: MartContext) -> None:
        self.execute(context, POSTGRES_DDL.format(schema=context.destination[0] or 'public'))

    def rebuild(self, context: MartContext):
        """
        Пересобрать витрину по месяцам, применяя накопившиеся изменения между блоками.

        Каждый блок читает актуальные на момент выполнения данные. Снимок, сделанный в начале
        всей пересборки, мог бы затереть изменения, применённые между блоками.

        Ключ витрины совпадает с ключом строки регистра, поэтому изменение даты обновляет строку
        на месте, не оставляя копии в прежнем месяце. Удаление здесь не требуется. Для витрины
        с другим ключом нужно заменять месяц целиком; см. zakazy_klientov_grouped.py.
        """
        schema = context.destination[0] or 'public'
        source = REBUILD_SOURCE_SQL.format(schema=schema)
        for label, begin, end in self.query(context, REBUILD_BLOCKS_SQL.format(schema=schema)):
            if context.rebuild_from and label <= context.rebuild_from:
                continue                      # этот месяц уже посчитан до перезапуска процесса

            with dbmerge(context.engine, tracker=context.tracker,
                         lease_handle=context.lease_handle, table_name="ZakazyKlientov", schema=context.destination[0],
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
        # delete_mode не задан (по умолчанию 'no'): удалять из витрины нечего. Строки из целевых
        # таблиц физически не исчезают — выпавшую из набора движений репликатор помечает
        # is_deleted_or_empty и гасит ресурсы, а запрос её не фильтрует. Значит такая строка
        # поступит сюда как обычное изменение и обновит строку витрины нулём и флагом.
        source = text(INCREMENT_SOURCE_SQL.format(schema=context.destination[0] or 'public')).bindparams(
            last_run_at=context.watermark)
        with dbmerge(context.engine, tracker=context.tracker,
                     lease_handle=context.lease_handle, table_name="ZakazyKlientov", schema=context.destination[0],
                     source_query=source) as merge:
            merge.exec()

        context.logger.info(
            f'Data Mart changes applied since {context.watermark}; '
            f'Next run will apply since {context.next_watermark}')


def main() -> None:
    logging.basicConfig(level=os.environ.get('ONECDC_LOG_LEVEL', 'INFO').strip().upper() or 'INFO')
    schema = os.environ.get('ONECDC_DB_SCHEMA')
    engine = create_engine(os.environ['ONECDC_DB_URL'], pool_pre_ping=True)
    try:
        with MergeTracker(engine, schema=schema) as tracker:
            mart = ZakazyKlientov(engine, tracker=tracker, schema=schema)
            if not mart.run_once(rebuild=True):
                logging.getLogger(__name__).warning('Пересборка запрошена, но не выполнена в этом процессе')
    finally:
        engine.dispose()


if __name__ == '__main__':
    main()
