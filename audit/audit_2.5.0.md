# Технический аудит, аудит безопасности, верификация внешних отчётов и план оптимизации OneCDC (v2.5.0)

> [!IMPORTANT]
> Отчёт объединяет:
> 1. **Независимый аудит кодовой базы** (`src/onecdc/`, `config/`, `examples/`, `onecdc-*.bsl`, `Dockerfile`, `docker-supervisor.py`, `.github/workflows/ci.yml`) и реального кода зависимостей (`dbmerge 2.10.0`, `xmltodict 1.1.1`, `SQLAlchemy 2.x`, `requests`), выполненный с учётом всех корневых `.md`-документов проекта ([README.md](file:///J:/onecdc/README.md), [DESIGN.md](file:///J:/onecdc/DESIGN.md), [README_API.md](file:///J:/onecdc/README_API.md), [README_DB.md](file:///J:/onecdc/README_DB.md), [README_ENV.md](file:///J:/onecdc/README_ENV.md), [MARTS.md](file:///J:/onecdc/MARTS.md), [PLAN.md](file:///J:/onecdc/PLAN.md), [CHANGELOG.md](file:///J:/onecdc/CHANGELOG.md)).
> 2. **Покодовую верификацию функционального внешнего отчёта** [report.md](file:///J:/onecdc/audit/onecdc_250_pg16_53a1330/report.md) (**28 находок `#01..#28` + 3 замечания по 1С BSL**) — все подтверждённые пункты интегрированы в **F-01 .. F-25** и **PERF-03** (матрица сверки — **Раздел 4.1**).
> 3. **Покодовую верификацию внешнего аудита безопасности** [security_2.5.0_53a1330.md](file:///J:/onecdc/audit/security_2.5.0_53a1330.md) (**10 областей контроля `S01..S10` + 9 мер практического плана**) — все подтверждённые кодовые, конфигурационные, Docker- и CI-проблемы включены в карточки **F-26 .. F-29** (и дополнения к **F-14, F-15, F-17**), а организационно-инфраструктурные меры развёртывания выделены в матрице сверки (**Раздел 4.2**).
> 4. **Верифицированный план ускорения работы и повышения стабильности** (**PERF-01 .. PERF-06**, **STAB-01 .. STAB-04**) без предположений и догадок.

---

## 1. Учтённые архитектурные решения (By Design — исключены из находок)

Следующие особенности поведения явно задокументированы в корневых `.md`-файлах как осознанные архитектурные компромиссы (или ограничения стандартного интерфейса OData 1С) и **не считаются дефектами**:

1. **Подтверждение пакетов с неподдерживаемыми классами объектов 1С (`CHANGES LOST`)**: константы, регистры расчёта, планы счетов, планы видов характеристик/расчёта, бизнес-процессы и задачи пропускаются с `ERROR: CHANGES LOST`, а пакет подтверждается, чтобы не блокировать весь план обмена ([README.md](file:///J:/onecdc/README.md#L326-L333), [DESIGN.md](file:///J:/onecdc/DESIGN.md#L230-L261)). Также перенос констант и регистров расчёта модулем `onecdc-throttle-module.bsl` явно отмечен в [DESIGN.md](file:///J:/onecdc/DESIGN.md#L257-L261) (в **F-15** вынесены только незадокументированные дефекты `onecdc-form-module.bsl` и `onecdc-throttle-module.bsl`).
2. **Политика пропуска неразбираемых объектов после `PARSE_FAILURE_LIMIT = 3` циклов**: осознанная защита плана обмена от вечной остановки на одной неопубликованной табличной части ([DESIGN.md](file:///J:/onecdc/DESIGN.md#L834-L875)). В находки включены только дефекты, обходящие этот лимит, ложно активирующие его или оставляющие объект частично записанным (**F-05**, **F-13**, **F-19**).
3. **Отказ от выгрузки субконто регистра бухгалтерии (`ExtDimensions`)**: ограничение виртуальной таблицы `RecordsWithExtDimensions` в 1С ([DESIGN.md](file:///J:/onecdc/DESIGN.md#L156-L203)).
4. **Пагинация через `$skip` и отсутствие согласованного снимка при конкурентных изменениях источника**: ограничения сравнения и сортировки ссылок в OData 1С и возможные временные ложные пометки `mark_missing` при смещении выборки ([DESIGN.md](file:///J:/onecdc/DESIGN.md#L948-L1005), [DESIGN.md](file:///J:/onecdc/DESIGN.md#L1506-L1528)).
5. **Мягкое удаление через `is_deleted_or_empty = True`, фиктивные записи пустых наборов с `LineNumber = 1` и обнуление числовых ресурсов регистров в `NULL`** ([README_DB.md](file:///J:/onecdc/README_DB.md#L79-L133)).
6. **Бессрочное закрепление имён в `onecdc_name_claims` и архивация колонок/таблиц с суффиксом `_Old_<хэш>` при смене типов в 1С** ([README.md](file:///J:/onecdc/README.md#L368-L382), [README_DB.md](file:///J:/onecdc/README_DB.md#L280-L303)).
7. **Запрет прямой `full_load()` для табличной части** ([DESIGN.md](file:///J:/onecdc/DESIGN.md#L1045-L1072)) — в **F-23** вынесена только несогласованность с `request_full_load()`, который ставит невыполнимую заявку на табличную часть в очередь БД.
8. **Удаление таблиц `tmpkeys_*` старше 24 часов по метке времени в имени без проверки владельца** для выгрузок длительнее суток ([README_DB.md](file:///J:/onecdc/README_DB.md#L148-L155)) — в **F-12** включены только ошибка часовых поясов, захват чужих пользовательских таблиц из-за `LIKE 'tmpkeys_%'` и гонка параллельного `DROP TABLE IF EXISTS`.
9. **Сохранение прежнего артикула в агрегатной витрине `ZakazyKlientovGrouped` при изменении *только* справочника номенклатуры** ([zakazy_klientov_grouped.py](file:///J:/onecdc/config/handlers/zakazy_klientov_grouped.py#L8-L10)) — в **F-03** вынесено другое, незадокументированное явление: физическое удаление из витрины данных *чужих неизменившихся заказов* при приходе документа или смене его номера/года.
10. **Разрешение открытого `http://` с однократным `WARNING` при старте (`_warn_if_credentials_go_in_clear`) и вывод неконвертируемого бизнес-значения только на уровне `DEBUG`** ([PLAN.md](file:///J:/onecdc/PLAN.md#L35-L37), [test_secrets_in_logs.py](file:///J:/onecdc/tests/test_secrets_in_logs.py#L82-L121)) — сами эти два решения являются *by design*; в находку безопасности **F-26** включены только реальные утечки секретов и бизнес-данных на штатном уровне `INFO`/`ERROR` (пароль БД в `_check_engine`, SQL-параметры без `hide_parameters=True`, превью тела ответа сервера и неудаляемый `/tmp/*-restore.json`).

---

## 2. Сводный реестр подтверждённых находок (F-01 .. F-29)

| ID | Критичность | Область | Источник / Сверка | Краткое описание проблемы |
|---|---|---|---|---|
| **F-01** | **Critical** | БД / Конкурентность / Алгоритмы | Наш аудит + Ext `#03..#05`, `S09` | Пробои SQL-fencing полной выгрузки (`in_(held_objects)`, отсутствие уникального токена захвата против ABA, отсутствие fencing на `INSERT` и `mark_missing`, тихая потеря страниц при `EXISTS = FALSE` с «воскрешением» heartbeat и ложным `completed`) |
| **F-17** | **Critical** | БД / Crash Recovery / Сверка | Подтв. Ext `#01`, `S09` | `UNLOGGED`-таблица `tmpkeys_*` молча очищается PostgreSQL при crash-recovery между страницами `full_load`, после чего `mark_missing` помечает удалёнными все живые строки объекта и гасит ресурсы регистров в `NULL` |
| **F-18** | **Critical** | CDC / Полная выгрузка / Алгоритмы | Подтв. Ext `#06`, `S09` | Повторное чтение неподтверждённого пакета CDC (`A → B → A`) во время `full_load` не поднимает `merged_on` у регистров и ТЧ даже при `always_touch=True`, позволяя устаревшему снимку `full_load` (`B`) перезаписать подтверждённые данные (`A`) |
| **F-02** | **High** | БД / Миграции / Безопасность | Наш аудит + Ext `#19, #20` | Падение авто-миграции `timestamptz` на view с `GRANT ... TO PUBLIC` или ролями в кавычках, потеря `WITH (...)` (`security_invoker`, `security_barrier`, `check_option`), триггеров/комментариев view и пропуск миграции после сбоя старта |
| **F-03** | **High** | Алгоритмы / Витрины | Наш аудит + Ext `#22` | Уничтожение строк других документов в `ZakazyKlientovGrouped` и `ZakazyKlientovGroupedClickHouse` при переходе заказа из прежней группы `(Number, Year)` или из группы сирот `('', 0)` |
| **F-04** | **High** | БД / Схема / Конкурентность | Наш аудит + Ext `#17, #18` | Обход `RESERVED_FIELD_NAMES` в `NameMapper.prefetch()`, коллизия латинских полей 1С со служебными полями, пустой идентификатор `""` для поля из `'Ь'`/`'Ъ'` (крэш `ArgumentError`) и гонка по `_claims` без блокировки |
| **F-05** | **High** | 1С / OData / Метаданные | Наш аудит + Ext `#10, #23` | Отсутствие проверки формата OData на `/$metadata`: HTTP 200 HTML обнуляет метаданные, вызывая потерю `deleted-entry` **с 1-го же цикла** и остальных изменений за 3 цикла; плюс `AttributeError` при нескольких `<Schema>` |
| **F-06** | **High** | Архитектура / Конфигурация / БД | Наш аудит | Штатное пустое значение `ONECDC_DB_SCHEMA=` из `.env.example` роняет `request_full_load` и `runner_marts.py` (`CREATE SCHEMA ""`), а при `schema=None` и `current_schema() != 'public'` витрины пишут мимо схемы репликатора |
| **F-07** | **High** | Архитектура / Сигналы | Наш аудит | Перезапись `SIGTERM`/`SIGINT` в `config/runner.py` отключает процессный флаг `_stop_requested`, ломая остановку `full_load` между страницами в cron-режиме и создавая окно потери сигнала на старте |
| **F-09** | **High** | Алгоритмы / 1С / Пагинация | Наш аудит + Ext `#23, #25`, `S10` | Дефекты оконной выгрузки: отключение дробления при `start <= oldest`, незащищённый и безлимитный `read_date_bound`, `OverflowError` возле `0001-01-01`/`9999-12-31`, каскад OOM на дырах истории и вечная деградация от `502/503/504` |
| **F-19** | **High** | CDC / Разбор регистров | Подтв. Ext `#09` | Отсутствие проверок `self._is_cdc` в `DataReader._get_register_records` портит движения регистра строкой `LineNumber=0`, вешает план обмена на `NoKeyError` мимо `PARSE_FAILURE_LIMIT` или молча теряет удаление набора |
| **F-20** | **High** | Архитектура / Узел обмена | Подтв. Ext `#13` | Документированный режим автоподсказки узла обмена (`queue_guid=""` / пустой `ONECDC_QUEUE_GUID`) недостижим через `Replicator.run_once()`, `run_forever()` и CLI из-за отказа `_claim_node()` на несозданной строке аренды |
| **F-21** | **High** | БД / Схемы / Конфигурация | Подтв. Ext `#14`, `S09` | Схема временных таблиц `db_temp_schema` (`ONECDC_DB_TEMP_SCHEMA`) никогда не создаётся автоматически (`CREATE SCHEMA IF NOT EXISTS`), ломая первую же `full_load` на чистой БД из официального `README.md` / `docker-compose.yml` |
| **F-22** | **Med–High** | 1С / OData XML / Типы | Подтв. Ext `#11, #12` | Срезание значимых пробелов в строках и строковых PK независимых РС (`xmltodict` `strip_whitespace=True`) и игнорирование пустых типизированных скаляров `<d:Code m:type="Edm.String"/>` в `_scalar_property_value` |
| **F-26** | **Med–High** | Безопасность / Логи и утечки | Подтв. Sec `S05, S06` + наш аудит | Прямая утечка пароля БД в `_check_engine()`, дамп бизнес-данных в параметрах `SQLAlchemyError` (нет `hide_parameters=True` + `logger.exception` в `_log_failure`), сырые фрагменты тела ответа 1С на `ERROR` и неудаляемый `/tmp/*-restore.json` с правами по умолчанию |
| **F-08** | **Medium** | Алгоритмы / Время | Наш аудит | Двойное срабатывание `FullLoadCron` на одной секунде расписания и часовой сдвиг на переходах DST из-за смешивания `datetime.now()` и `time.monotonic()` |
| **F-10** | **Medium** | Краевые условия / Сверка | Наш аудит + Ext `#24, #25` | Расхождение фильтра чтения OData и SQL-области `mark_missing` для ISO-строк с часовым поясом/микросекундами и `OverflowError` при `date_to = date.max` (`9999-12-31`) |
| **F-11** | **Medium** | БД / Смена типов | Наш аудит + Ext `#21` | Потеря индекса `ix_<таблица>_merged_on` после архивации таблицы в `_retire_table` и лишняя вторая полная выгрузка всей истории из-за `or key_changed` на первой странице |
| **F-12** | **Medium** | БД / Конкурентность / Время | Наш аудит + Ext `#02`, `S09` | Искажение возраста `tmpkeys_*` при разных `TimeZone` сессий, удаление чужих таблиц `tmpkeysx...` из-за SQL-шаблона `LIKE 'tmpkeys_%'` и гонка `tuple concurrently updated` при параллельном `DROP TABLE IF EXISTS` |
| **F-13** | **Medium** | Обработка ошибок / Целостность | Наш аудит | Маскировка ошибок PostgreSQL под сбой чтения `$metadata` в CDC, частичное сохранение документа при ошибке одной из его ТЧ и создание 3-колоночных таблиц из `deleted-entry` |
| **F-14** | **Medium** | Архитектура / Пулы БД / TLS | Наш аудит + Ext `#16`, `S01, S04` | Утечка `MergeTracker.heartbeat_engine` в `onecdc.__main__` (`mode=once`), потеря `connect_args` (ослабление TLS `sslmode=verify-full` и сдвиг `search_path`) / `creator` в `lease_engine()` и маскирование пароля в ключе `_LEASE_ENGINES` |
| **F-15** | **Medium** | 1С / BSL-модули / Аудит 1С | Наш аудит + Ext `BSL`, `S03` | Регистрация неподдерживаемых классов, отсутствие `ЗаписьЖурналаРегистрации` при массовой очистке очередей/смене публикации OData, коллизия кода узла в `УникальныйКодУзла`, срыв `ХранилищеОбщихНастроек.Сохранить` и гонка переносов в дросселе |
| **F-23** | **Medium** | API / Очередь выгрузок | Подтв. Ext `#15` | `request_full_load()` ставит в очередь БД табличные части (`full_load_is_required=True`), которые `Replicator.full_load()` категорически отвергает, порождая бесконечный цикл ретраев в `run_forever` |
| **F-24** | **Medium** | Конкурентность / Циклы | Подтв. Ext `#07, #27`, `S09` | Внутрипроцессная гонка `run_once()` на общем экземпляре `Replicator` (`Lease.acquire` пропускает тот же `self.owner`) и падение `StopSignal.wait()` с `ValueError: sleep length must be non-negative` вне `try/except` |
| **F-27** | **Medium** | Безопасность / Секреты и контейнер | Подтв. Sec `S02, S07, S10` | Отсутствие поддержки файловых секретов (`*_FILE`), наследование лишних секретов между `runner.py` и `runner_marts.py` в `docker-supervisor.py`, окно TOCTOU при создании сокета в `/tmp` и недоступность лимитов памяти/таймаутов через `ONECDC_*` |
| **F-28** | **Medium** | Безопасность / Привилегии БД | Подтв. Sec `S04` | Выполнение `CREATE INDEX` на исходных таблицах репликатора внутри `setup()` витрин (`ZakazyKlientov*`) требует прав владельца таблиц источника и блокирует принцип минимальных привилегий (`SELECT`-only роль для витрин) |
| **F-29** | **Medium** | Безопасность / Supply Chain & CI | Подтв. Sec `S08` | Сборка `Dockerfile` устанавливает транзитивные зависимости с PyPI без `uv.lock` и хэшей на плавающем базовом теге, `docker-compose.yml` использует `:latest`, а `.github/workflows/ci.yml` не ограничивает `permissions` и не пинит SHA внешних Actions |
| **F-16** | **Low–Med** | Краевые условия / Runtime | Наш аудит + Ext `#26` | Ложная запись `mark_missing_performed=true` в лог при отказе `_mark_missing_rows`, ложная пометка по пользовательскому полю `Active`, префиксный захват чужих таблиц в `_full_load_tables`, `<message>` без `m:` и отсутствие таймаутов в `docker-supervisor.py` |
| **F-25** | **Low–Med** | OData XML / Защита от порчи | Подтв. Ext `#08` | Atom-ответ `<feed>` с явным префиксом пространства имён (`<a:entry>`) молча трактуется как пустая выдача (0 записей), что при `full_load(mark_missing=True)` способно пометить удалённой всю таблицу |

---

## 3. Детальный разбор подтверждённых находок

---

### [F-01] Нарушение SQL-fencing полной выгрузки и тихая потеря страниц данных с ложной отметкой `completed`

- **Критичность**: **Critical** (потеря данных и нарушение инварианта целостности полной выгрузки; объединяет наш аудит и подтверждённые пункты `#03`, `#04`, `#05` внешнего отчёта)
- **Затронутые модули**: [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1336-L1355), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1597-L1608), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1966-L2015), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L2149-L2169), [db_writer.py](file:///J:/onecdc/src/onecdc/db_writer.py#L229-L239), [full_load_claim.py](file:///J:/onecdc/src/onecdc/full_load_claim.py#L196-L203), [full_load_keys.py](file:///J:/onecdc/src/onecdc/full_load_keys.py#L38-L69), [full_load_keys.py](file:///J:/onecdc/src/onecdc/full_load_keys.py#L224-L241).

#### Находка
Архитектура OneCDC ([DESIGN.md](file:///J:/onecdc/DESIGN.md#L1786-L1794)) опирается на SQL-fencing (`EXISTS` по захвату объекта внутри самого SQL-оператора записи страницы), чтобы процесс/поток, чей захват истёк (`CLAIM_HEARTBEAT_TTL = 90s`), не мог записать устаревший снимок. В текущей реализации обнаружены **пять взаимосвязанных дефектов**, которые как пропускают запись потерявшего захват потока, так и вызывают **молчаливую потерю страниц истории с успешным снятием заказа `full_load_is_required = False`**:

1. **Проверка *любого* захваченного объекта процесса вместо объекта текущего прогона + проблема ABA внутри одного `Replicator`**: `_full_load_lease_guard()` строит предикат `table.c.object_full_name.in_(sorted(self._full_load_claim.held_objects()))`. Когда `full_load_workers >= 2` потоков работают в одном `Replicator` и поток №2 держит живой захват `Catalog_B`, условие `EXISTS` для потока №1 (`Document_A`) остаётся **`TRUE` даже после перехвата `Document_A` другим процессом**! Кроме того, если поток №1 подвис и потерял захват `Document_A`, а другой рабочий поток *того же самого* экземпляра `Replicator` повторно захватил `Document_A`, значение `full_load_owner == self.owner` совпадает (внутрипроцессная проблема ABA) — без уникального токена конкретного прогона (`claim_token`) старый поток проходит проверку владения! Наконец, при пустом `held_objects()` метод возвращает `None` (полное отключение guard'а вместо запрета записи).
2. **Отсутствие fencing на фазе `INSERT` для документов, справочников и независимых регистров**: в `DBWriter.save()` при `not object_key` передаётся только `update_condition`, а **`insert_condition` не передаётся вовсе** — потерявший захват поток беспрепятственно вставляет строки.
3. **Отсутствие fencing в `mark_missing` и `mark_orphaned_table_part`**: финальные массовые `UPDATE`, помечающие отсутствующие строки `is_deleted_or_empty = True` и сбрасывающие ресурсы регистров в `NULL`, не содержат `EXISTS`-проверки живого захвата.
4. **Тихая потеря страниц при `EXISTS = FALSE` и «воскрешение» протухшего захвата**: когда из-за временной паузы сети/БД/контейнера (>90 с) `full_load_heartbeat_at` протух, но другой процесс объект ещё не перехватил (`full_load_owner` прежний), `_full_load_lease_guard()` вычисляется в SQL как `FALSE`. `dbmerge` при ложном `update_condition` / `insert_condition` / `delete_condition` **не выбрасывает исключение**, а штатно возвращает нулевые счётчики (`0` вставок/обновлений)! Цикл `_load_pages` продолжает листать `skip += page`, теряя страницы, при этом ключи потерянных страниц всё равно добавляются в `FullLoadKeys`. Затем `FullLoadClaim.heartbeat()` восстанавливает связь и выполняет безусловный `UPDATE onecdc_metadata_objects SET full_load_heartbeat_at = now() WHERE full_load_owner = :owner` (без проверки, не истёк ли уже TTL!), «воскрешая» захват. В конце прогона `mark_full_loaded` видит `full_load_owner == owner`, ставит `status = 'completed'`, обновляет `last_full_load_dt` и **снимает заявку `full_load_is_required = False`**, хотя часть страниц в БД так и не попала (а CDC в окно протухшего захвата работал с `always_touch=False`).

#### Доказательства
- [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L2158-L2168) — `in_(sorted(objects))` вместо имени объекта текущего `_LoadRun` и `return None` при пустом множестве.
- [db_writer.py](file:///J:/onecdc/src/onecdc/db_writer.py#L229-L239) — отсутствие `insert_condition=self._still_ours()` при `not object_key`.
- [full_load_keys.py](file:///J:/onecdc/src/onecdc/full_load_keys.py#L224-L241) и [full_load_keys.py](file:///J:/onecdc/src/onecdc/full_load_keys.py#L57-L69) — отсутствие `lease_guard` в `mark_missing` и `mark_orphaned_table_part`.
- [full_load_claim.py](file:///J:/onecdc/src/onecdc/full_load_claim.py#L196-L203) — безусловное продление протухшего heartbeat по `full_load_owner == self.owner`.

#### Как нашли / Верификация
Сквозная трассировка `_LoadRun` (`ContextVar`), многопоточного пула `full_load_workers`, SQL-условий `dbmerge/dbmerge.py` и конечного автомата `FullLoadClaim` (подтверждено также пробами `#03`, `#04`, `#05` внешнего аудита).

#### Описание теста
1. **Перекрёстный захват и ABA**: захватить `Catalog_A` и `Catalog_B` одним `Replicator`; переписать в БД `full_load_owner = 'other'` только у `Catalog_A` — `writer.save('Catalog_A', ..., full_load_started_at=...)` обязан заблокировать и `UPDATE`, и `INSERT`, и прервать прогон ошибкой потери захвата. То же — если `Catalog_A` освобождён и заново захвачен с новым `claim_token` вторым потоком того же `Replicator`.
2. **Протухание и воскрешение heartbeat**: на выгрузке из 3 страниц состарить `full_load_heartbeat_at` перед 2-й страницей на `CLAIM_HEARTBEAT_TTL + 10` с, затем вызвать `claim.heartbeat()`. Прогон обязан завершиться ошибкой потери захвата (`status='failed'`), `full_load_is_required` обязан остаться `True`.

#### Предложение по улучшению
1. При каждом `claim(object_name)` генерировать уникальный токен прогона (например, `owner_token = f"{self.owner}:{uuid4().hex[:8]}"` в колонке `full_load_owner` либо отдельном поле `full_load_claim_id`), хранить его в `_LoadRun` (`ContextVar`) и проверять в `_full_load_lease_guard()` строго пару `(object_full_name == run.name, full_load_owner == run.claim_token, full_load_heartbeat_at >= now() - TTL)`. Если `run` активен, но токен уже не удерживается — возвращать `literal(False)`, а не `None`.
2. В `DBWriter.save()` при `not object_key` и `started_at is not None` передавать `insert_condition=self._still_ours()`.
3. Включить тот же `lease_guard` в `WHERE` операторов `FullLoadKeys.mark_missing()` и `mark_orphaned_table_part()`.
4. В `FullLoadClaim.heartbeat()` продлевать только ещё живые захваты (`AND full_load_heartbeat_at >= now() - TTL`), а после записи каждой страницы и перед `mark_missing` / `mark_full_loaded` проверять `claim.still_mine(run.name, run.claim_token)`, прерывая прогон исключением потери захвата с сохранением заявки в очереди.

#### Критерии приемки исправлений
- Потеря или истечение TTL захвата конкретного прогона гарантированно блокирует `INSERT`, `UPDATE`, `DELETE/MARK`, `mark_missing` и `mark_orphaned_table_part` даже при живых соседних воркерах того же `Replicator`.
- Ни одна страница не может быть молча отброшена ложным `lease_guard` с последующим закрытием прогона как `completed`.

---

### [F-17] Молчаливая очистка `UNLOGGED`-таблицы `tmpkeys_*` при crash-recovery PostgreSQL приводит к массовой ложной пометке удаления всей таблицы в `mark_missing`

- **Критичность**: **Critical** (массовая порча данных: пометка всех неизменившихся живых записей удалёнными и обнуление числовых ресурсов регистров в `NULL`; подтверждённая находка `#01` внешнего отчёта)
- **Затронутые модули**: [full_load_keys.py](file:///J:/onecdc/src/onecdc/full_load_keys.py#L135-L145), [full_load_keys.py](file:///J:/onecdc/src/onecdc/full_load_keys.py#L180-L190), [full_load_keys.py](file:///J:/onecdc/src/onecdc/full_load_keys.py#L224-L241), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1480-L1487), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1950-L1964).

#### Находка
`FullLoadKeys` создаёт таблицу увиденных ключей `tmpkeys_*` с префиксом **`UNLOGGED`** ([full_load_keys.py](file:///J:/onecdc/src/onecdc/full_load_keys.py#L140)), при этом счётчик собранных ключей `self.collected` ведётся исключительно в памяти Python, без сверки с фактическим содержимым таблицы в БД (комментарий на строках 142–144 прямо говорит: *«Считаем в памяти, а не SELECT COUNT(*) в конце»*).

По штатной семантике PostgreSQL при любом аварийном перезапуске СУБД (OOM-kill постмастера, `pg_ctl stop -m immediate`, перезапуск контейнера/узла БД, failover на реплику, где `UNLOGGED`-таблицы не реплицируются) сама таблица `tmpkeys_*` остаётся в системном каталоге `pg_class`, но **PostgreSQL автоматически усекает её до 0 строк (`TRUNCATE`) на фазе crash recovery**!

Если перезапуск PostgreSQL произошёл в те секунды/минуты, пока Python-воркер ждал очередную тяжёлую XML-страницу от 1С (соединение с БД в этот момент в пуле простаивало), происходит катастрофическая цепочка:
1. На следующей странице `engine` с включённым `pool_pre_ping=True` прозрачно переоткрывает соединение к поднявшемуся PostgreSQL **без единого исключения** в Python.
2. Оставшиеся страницы дописывают свои ключи в уже обнулённую `tmpkeys_*` (либо, если перезапуск случился перед финальным пустым ответом последней страницы, `tmpkeys_*` остаётся полностью пустой — `0` строк при `keys.collected == 1_000_000`).
3. Вызывается `keys.mark_missing(...)`: анти-join `NOT EXISTS (SELECT 1 FROM tmpkeys_*)` не находит ключей всех предыдущих страниц, помечает все не затронутые на текущем прогоне строки (`merged_on < started_at`, например строки с идентичными значениями, которые `dbmerge` не обновлял!) флагом **`is_deleted_or_empty = True`**, **сбрасывает все числовые ресурсы регистров в `NULL`**, пишет в лог `missing rows checked against 1000000 collected keys` и закрывает прогон со статусом `completed`!

#### Доказательства
- [full_load_keys.py](file:///J:/onecdc/src/onecdc/full_load_keys.py#L136-L145):
  ```python
  self.table = Table(..., prefixes=['UNLOGGED'] if engine.dialect.name == 'postgresql' else [])
  # Сколько ключей собрано за прогон. Считаем в памяти, а не SELECT COUNT(*) в конце...
  ```
- [full_load_keys.py](file:///J:/onecdc/src/onecdc/full_load_keys.py#L236-L241) — `mark_missing` выполняет `UPDATE target` без проверки целостности `self.table`.

#### Как нашли / Верификация
Верификация находки `#01` внешнего отчёта по исходному коду `FullLoadKeys`, настройкам пула `pool_pre_ping=True` и документации PostgreSQL по `UNLOGGED` relations при crash recovery. Полностью подтверждено.

#### Описание теста
Загрузить в целевую таблицу `AccumulationRegister_Продажи` 100 записей с `merged_on` в прошлом. Запустить `rep.full_load('AccumulationRegister_Продажи', batch_size=50)` (данные в 1С совпадают с БД, поэтому `dbmerge` не меняет `merged_on` существующих строк). После чтения 1-й страницы сымитировать crash-recovery усечением `TRUNCATE TABLE tmpkeys_...` на стороне БД. Убедиться, что без исправления после 2-й страницы первые 50 живых записей получают `is_deleted_or_empty = True` и `Amount = NULL`, а после исправления `mark_missing` отказывается выполняться, бросает исключение целостности ключей и оставляет данные нетронутыми (а заявку `full_load_is_required` — активной).

#### Предложение по улучшению
1. Перевести `FullLoadKeys` (`tmpkeys_*`) по умолчанию на обычную WAL-логируемую таблицу PostgreSQL (убрав `prefixes=['UNLOGGED']`, что согласуется с [PLAN.md](file:///J:/onecdc/PLAN.md#L41) и рекомендацией `S09` аудита безопасности): ключи пишутся один раз на страницу (узкие строки из 1–3 полей PK), зато таблица переживает crash-recovery и реплицируется на standby-узлы при failover.
2. Дополнительно внутри транзакции `FullLoadKeys.mark_missing()` (и `missing_rows()`) перед `UPDATE` сверять `SELECT count(*) FROM tmpkeys_* == self.collected` (и `pg_postmaster_start_time()`, если `UNLOGGED` когда-либо оставлен опцией): при любом несовпадении возбуждать `RuntimeError`, прерывая прогон без `mark_missing` и сохраняя `full_load_is_required = True`.

#### Критерии приемки исправлений
- Усечение `tmpkeys_*` или перезапуск PostgreSQL в любой точке `full_load` (включая выгрузку с `0` записей при проверке `pg_postmaster_start_time()`) гарантированно прерывает прогон до выполнения `mark_missing`, не помечая ни одной живой строки удалённой.

---

### [F-18] Повторное чтение неподтверждённого пакета CDC (`A → B → A`) во время `full_load` не поднимает `merged_on` у регистров и ТЧ, позволяя устаревшему снимку затереть подтверждённые данные

- **Критичность**: **Critical** (тихая перезапись актуального значения устаревшим снимком `full_load` после успешного `NotifyChangesReceived`; подтверждённая находка `#06` внешнего отчёта)
- **Затронутые модули**: [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1114-L1139), [db_writer.py](file:///J:/onecdc/src/onecdc/db_writer.py#L222-L265), [db_writer.py](file:///J:/onecdc/src/onecdc/db_writer.py#L317-L348).

#### Находка
В [DESIGN.md](file:///J:/onecdc/DESIGN.md#L1720-L1765) подробно разобрана классическая гонка `A → B → A` между полной выгрузкой и CDC, ради которой введён флаг `always_touch=True`: если объект прямо сейчас выгружается (`object_name in live_claims` или его владелец для ТЧ), CDC включает `always_touch=True`, чтобы `dbmerge` обновил строку и поднял `merged_on >= started_at` даже при совпадении бизнес-полей со старым значением `A` в БД.

Однако реализация `always_touch=True` в `DBWriter._noisy_fields()` ([db_writer.py](file:///J:/onecdc/src/onecdc/db_writer.py#L337-L338)) просто возвращает `skip_compare_fields = []`, полагаясь на то, что **хотя бы одно служебное поле (`exchange_message_no` или `DataVersion`) отличается от записанного в БД**! Это предположение **нарушается при любом ретрае неподтверждённого пакета CDC** для всех таблиц, не имеющих `DataVersion` (все **регистры накопления, бухгалтерии, сведений** и все **табличные части** документов/справочников):

1. В момент `t1` цикл CDC читает пакет `MessageNo = N` (в котором сумма регистра / строки ТЧ равна `17`), успешно сохраняет строку в PostgreSQL с `(Amount = 17, exchange_message_no = N, merged_on = t1)`, но **падает до отправки `NotifyChangesReceived(N)`** (сетевой сбой к 1С, рестарт контейнера, отказ на другом объекте пакета).
2. Пользователь в 1С меняет сумму `17 → 99`.
3. В момент `t2 > t1` стартует `full_load` регистра/документа (`started_at = t2`) и успевает прочитать из 1С страницу со значением `99` (но ещё не записал её в БД).
4. Пользователь в 1С возвращает сумму `99 → 17` (регистрация изменений остаётся в том же неподтверждённом пакете `<= N`).
5. В момент `t3 > t2` CDC перечитывает пакет `MessageNo = N` из 1С: теперь 1С отдаёт актуальную сумму `17` с **тем же самым `exchange_message_no = N`**. CDC видит активный `full_load` и вызывает `writer.save(..., always_touch=True)`.
6. В `dbmerge` со `skip_compare_fields = []` **абсолютно все колонки** входящей строки `(Amount = 17, exchange_message_no = N, is_deleted_or_empty = False)` побитово равны строке в PostgreSQL! `dbmerge` генерирует `UPDATE ... WHERE (target IS DISTINCT FROM source)` → **`0 rows updated`**, оставляя в БД старый **`merged_on = t1 < t2`**!
7. CDC успешно вызывает `NotifyChangesReceived(N)`, удаляя регистрацию изменения в 1С навсегда. Следом поток `full_load` проверяет `merged_on < started_at` (`t1 < t2` — **истинно!**) и **перезаписывает актуальное `17` устаревшим снимком `99`**!

#### Доказательства
- [db_writer.py](file:///J:/onecdc/src/onecdc/db_writer.py#L337-L348):
  ```python
  if always_touch:
      return []
  ```
- В `dbmerge/dbmerge.py` оператор `UPDATE` при `skip_compare_fields=[]` обновляет `merged_on = now()` **только** у тех строк, где хотя бы одно поле `target.col IS DISTINCT FROM source.col`. У регистров и табличных частей поля `DataVersion` не существует, а `exchange_message_no` при повторе неподтверждённого пакета совпадает.

#### Как нашли / Верификация
Верификация находки `#06` внешнего отчёта путём сопоставления логики `DBWriter._noisy_fields(always_touch=True)` с генерацией `WHERE`-предиката `IS DISTINCT FROM` в `dbmerge 2.10.0`. Полностью подтверждено.

#### Описание теста
1. Записать через CDC (`exchange_message_no=10, always_touch=False`) набор движений `AccumulationRegister_Продажи` с `Amount = 17` (зафиксируется `merged_on = t1`).
2. Получить из БД `started_at = t2 > t1` и захватить объект в `FullLoadClaim`.
3. Повторно записать через CDC тот же набор с `Amount = 17`, **тем же `exchange_message_no = 10`** и `always_touch=True`.
4. Затем вызвать `writer.save(..., Amount = 99, full_load_started_at = started_at)`. Проверить, что в таблице осталось актуальное значение **`17`**, а `merged_on >= started_at` (сейчас шаг 3 не меняет `merged_on`, и шаг 4 перезаписывает строку на `99`!).

#### Предложение по улучшению
При `always_touch=True` гарантировать подъём `merged_on = func.now()` для всех ключей/групп, присутствующих во входящем пакете CDC, даже когда значения всех колонок совпали с уже лежащими в таблице. На уровне `DBWriter.save()` (без необходимости менять `dbmerge`) при `always_touch=True`:
- внутри `exec_fn` (в одной транзакции/вызове `tracker.exec` с `merge.exec`) либо выполнять дополнительный целевой `UPDATE target SET merged_on = now() WHERE <ключ/группа входит в пакет> AND (merged_on IS NULL OR merged_on < transaction_timestamp())` (для таблиц с `object_key` — по множеству значений `object_key` пакета, для таблиц без `object_key` при небольшом размере батча CDC — по PK пакета), либо поддержать режим безусловного touch в `dbmerge`.

#### Критерии приемки исправлений
- При `always_touch=True` повторная запись строки с идентичными бизнес-полями и тем же `exchange_message_no` гарантированно поднимает `merged_on` до времени текущей транзакции, блокируя перезапись более ранним снимком `full_load`.

---

### [F-02] Аварийное падение авто-миграции `timestamptz` на представлениях с правами `PUBLIC` или ролями в кавычках, потеря атрибутов `VIEW` (`security_invoker` и др.) и пропуск миграции при повторном старте

- **Критичность**: **High** (отказ старта репликатора на базе с BI-правами и тихое ослабление безопасности представлений `security_invoker` в PostgreSQL 15+; объединяет наш аудит и подтверждённые пункты `#19`, `#20` внешнего отчёта)
- **Затронутый модуль**: [db_logs.py](file:///J:/onecdc/src/onecdc/db_logs.py#L217-L325).

#### Находка
При автоматическом переводе `merged_on` / `inserted_on` в `timestamptz` модуль `db_logs.py` удаляет (`DROP VIEW`) и пересоздаёт (`CREATE VIEW`) зависимые представления. В этой процедуре допущены **четыре дефекта**:
1. **Крэш на `GRANT ... TO PUBLIC`**: в `aclexplode(c.relacl)` привилегия `PUBLIC` имеет `acl.grantee = 0::oid`. Выражение `(0::oid)::regrole::text` в PostgreSQL возвращает строку `'-'`. Затем `_restore_views` выполняет `GRANT ... TO "-"`, падая с `UndefinedObject: role "-" does not exist`.
2. **Крэш на ролях с верхним регистром, дефисом или кириллицей**: для роли `"BI-Reader"` приведение `acl.grantee::regrole::text` **уже возвращает строку в двойных кавычках** (`'"BI-Reader"'`). Повторный вызов `preparer.quote(grantee)` удваивает их в `'"""BI-Reader"""'` и роняет миграцию с `UndefinedObject`. Кроме того, теряется `acl.is_grantable` (`WITH GRANT OPTION`).
3. **Потеря параметров безопасности `WITH (...)` (`c.reloptions`), колоночных привилегий/комментариев и `INSTEAD OF`-триггеров**: `pg_get_viewdef(v.oid, true)` возвращает только тело `SELECT`, но **не возвращает опции `c.reloptions`** (`WITH (security_invoker = true, security_barrier = true, check_option = local|cascaded)`). В PostgreSQL 15+ сброс `security_invoker = true` при пересоздании представления молча переводит view обратно в режим выполнения с правами владельца (`security_definer`), **отключая RLS и проверку прав конечного читателя**! Также при `DROP VIEW` без сохранения теряются колоночные ACL (`pg_attribute.attacl`), комментарии на колонках представления и `INSTEAD OF`-триггеры.
4. **Пропуск миграции после транзиентного сбоя старта**: в `align_merge_timestamps()` ключ схемы добавляется в `_MERGE_TIMESTAMPS_CHECKED.add(seen)` **до** обращения к БД ([db_logs.py](file:///J:/onecdc/src/onecdc/db_logs.py#L311-L314)). Если при старте `onecdc` в режиме `loop` соединение с БД мигнуло во время запроса каталогов или DDL откатился, все последующие ретраи `build()` в этом процессе навсегда пропускают миграцию.

#### Доказательства
- [db_logs.py](file:///J:/onecdc/src/onecdc/db_logs.py#L238-L242) и [db_logs.py](file:///J:/onecdc/src/onecdc/db_logs.py#L279-L295):
  ```sql
  SELECT acl.grantee::regrole::text, acl.privilege_type
    FROM pg_class c, aclexplode(c.relacl) acl
   WHERE c.oid = :view_oid AND acl.grantee <> c.relowner
  ```
  ```python
  conn.execute(text(f'CREATE VIEW {view.qualified}{columns} AS {view.definition}'))
  ...
  for grantee, privilege in view.grants:
      conn.execute(text(f'GRANT {privilege} ON {view.qualified} TO {preparer.quote(grantee)}'))
  ```
- [db_logs.py](file:///J:/onecdc/src/onecdc/db_logs.py#L311-L314) — `_MERGE_TIMESTAMPS_CHECKED.add(seen)` стоит перед `with engine.connect() as conn:`.

#### Как нашли / Верификация
Анализ системных каталогов PostgreSQL (`aclexplode`, `regrole`, `pg_class.reloptions`, `pg_attribute.attacl`) и порядка мутации `_MERGE_TIMESTAMPS_CHECKED` (дополнено подтверждёнными пунктами `#19`, `#20` внешнего аудита).

#### Описание теста
Создать таблицу со столбцом `"merged_on" timestamp` и представление `"T_view"` с `WITH (security_invoker = true, security_barrier = true)`, комментарием на колонке, `GRANT SELECT ON "T_view" TO PUBLIC` и `GRANT SELECT ON "T_view" TO "BI-Reader" WITH GRANT OPTION`. Вызвать `align_merge_timestamps(db.engine, db.schema)`: миграция должна пройти без ошибок, сохранив `reloptions`, комментарий колонки, `PUBLIC`, `"BI-Reader"` и `is_grantable`. При искусственном `OperationalError` на первой попытке повторный вызов обязан выполнить миграцию.

#### Предложение по улучшению
1. Заменить `acl.grantee::regrole::text` на `CASE WHEN acl.grantee = 0 THEN NULL ELSE pg_get_userbyid(acl.grantee) END` и читать `acl.is_grantable`; для `None` выдавать `TO PUBLIC`, иначе `TO {preparer.quote(grantee)}`, добавляя `WITH GRANT OPTION` при `is_grantable`.
2. Читать `c.reloptions` представления и подставлять `WITH ({', '.join(view.reloptions)})` в `CREATE VIEW`; сохранять и восстанавливать комментарии колонок (`col_description(c.oid, a.attnum)`) и колоночные `GRANT` (`aclexplode(a.attacl)`). Если на представлении обнаружен `INSTEAD OF`-триггер в `pg_trigger` — либо восстанавливать его через `pg_get_triggerdef(t.oid)`, либо явно отказывать с понятной диагностикой вместо тихого удаления триггера.
3. Перенести `_MERGE_TIMESTAMPS_CHECKED.add(seen)` в самый конец `align_merge_timestamps` — только после успешного коммита.

#### Критерии приемки исправлений
- Миграция `timestamptz` сохраняет права `PUBLIC`, роли со спецсимволами, `WITH GRANT OPTION`, `reloptions` (`security_invoker`, `security_barrier`, `check_option`) и колоночные метаданные представлений.
- Сбой соединения/транзакции во время миграции не блокирует её повтор при следующей попытке в том же процессе.

---

### [F-03] Потеря строк неизменившихся документов в агрегатных витринах `ZakazyKlientovGrouped` и `ZakazyKlientovGroupedClickHouse`

- **Критичность**: **High** (молчаливое физическое удаление валидных бизнес-данных из витрины при инкременте; наш аудит + подтверждённый пункт `#22` внешнего отчёта)
- **Затронутые модули**: [zakazy_klientov_grouped.py](file:///J:/onecdc/config/handlers/zakazy_klientov_grouped.py#L45-L70), [zakazy_klientov_grouped.py](file:///J:/onecdc/config/handlers/zakazy_klientov_grouped.py#L155-L162), [zakazy_klientov_grouped.py](file:///J:/onecdc/config/handlers/zakazy_klientov_grouped.py#L215-L227), [zakazy_klientov_grouped_clickhouse.py](file:///J:/onecdc/config/handlers/zakazy_klientov_grouped_clickhouse.py#L51-L82), [zakazy_klientov_grouped_clickhouse.py](file:///J:/onecdc/config/handlers/zakazy_klientov_grouped_clickhouse.py#L140-L147), [zakazy_klientov_grouped_clickhouse.py](file:///J:/onecdc/config/handlers/zakazy_klientov_grouped_clickhouse.py#L211-L223).

#### Находка
Оба агрегатных обработчика группируют строки по `("Number", "Year", "Artikul")`. Когда документ `Doc1` меняет номер/год либо его шапка впервые доезжает в БД *позже* движений регистра (переход из группы отложенных сирот `('', 0)` в `('Z-1', 2026)`), его прежняя группа `(old_Number, old_Year)` находится по `Recorder_Keys` запросом `PREVIOUS_GROUPS_SQL` и добавляется в `delete_condition=target_key.in_(previous)` при `delete_mode='delete'`.

Поскольку **`PREVIOUS_GROUPS_SQL` не включён в `affected_groups` запроса `INCREMENT_SOURCE_SQL`**, для покинутой группы `(old_Number, old_Year)` источник возвращает **0 строк**, даже если в этой группе остались движения **других** неизменившихся заказов `Doc2` (второй сирота в `('', 0)` либо второй заказ с тем же номером и годом другой организации). В результате `dbmerge` физически удаляет из витрины все строки старой группы вместе с суммами `Doc2`!

#### Доказательства
- [zakazy_klientov_grouped.py](file:///J:/onecdc/config/handlers/zakazy_klientov_grouped.py#L45-L50) — `affected_groups` содержит только новые `(Number, Year)`.
- [zakazy_klientov_grouped.py](file:///J:/onecdc/config/handlers/zakazy_klientov_grouped.py#L220-L225) — `delete_condition` удаляет все строки прежних `(Number, Year)` без их пересчёта.

#### Как нашли / Верификация
Проверка инварианта `delete_scope ⊆ source_recompute_scope` для `dbmerge(delete_mode='delete')`.

#### Описание теста
Загрузить движения трёх заказов: `first` (`'Z-1', 2026`, кол-во 5) с шапкой и два сироты `second` (2) и `third` (4) без шапок → `rebuild=True` даёт `('Z-1', 2026)=5` и `('', 0)=6`. Дослать шапку только для `second` (`'Z-1', 2026`) → инкремент обязан оставить `('Z-1', 2026)=7` и `('', 0)=4` (сейчас `('', 0)` удаляется целиком). Затем переименовать `first` в `'Z-2'` → инкремент обязан оставить `('Z-1', 2026)=2`, `('Z-2', 2026)=5`, `('', 0)=4`.

#### Предложение по улучшению
Включить прежние группы (`PREVIOUS_GROUPS_SQL` по изменившимся `Recorder`) через `UNION` непосредственно в `affected_groups` (`CHANGED_KEYS_SQL`) как в PostgreSQL-, так и в ClickHouse-обработчике, чтобы покинутые непустые группы полностью пересчитывались по оставшимся в них регистраторам.

#### Критерии приемки исправлений
- Двусторонний `EXCEPT ALL` между результатом инкремента и полным `REBUILD_SOURCE_SQL` возвращает `0` строк при частичном доезде шапок из `('', 0)` и при смене номера/года одного из одноимённых заказов.

---

### [F-04] Обход `RESERVED_FIELD_NAMES` в `NameMapper.prefetch()`, коллизия латинских полей, пустое имя колонки `""` для поля из `'Ь'`/`'Ъ'` и гонка потоков по `_claims`

- **Критичность**: **High** (подмена служебных колонок, аварийная остановка CDC/выгрузки на `sqlalchemy.exc.ArgumentError` мимо `PARSE_FAILURE_LIMIT` и `RuntimeError` в многопоточном режиме; наш аудит + подтверждённые пункты `#17`, `#18` внешнего отчёта)
- **Затронутые модули**: [name_mapper.py](file:///J:/onecdc/src/onecdc/name_mapper.py#L28-L47), [name_mapper.py](file:///J:/onecdc/src/onecdc/name_mapper.py#L85-L110), [name_mapper.py](file:///J:/onecdc/src/onecdc/name_mapper.py#L189-L231), [metadata_reader.py](file:///J:/onecdc/src/onecdc/metadata_reader.py#L676-L679), [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L884-L886).

#### Находка
1. **Обход проверки `RESERVED_FIELD_NAMES` в `prefetch()`**: в `_candidates()` транслитерированное имя из `RESERVED_FIELD_NAMES` (`merged_on`, `inserted_on`, `exchange_message_no`, `is_deleted_or_empty`) уводится хэшем, но `MetadataReader._sync_objects()` всегда вызывает `NameMapper.prefetch()` *до* разбора данных. В `prefetch()` кандидат строится через `fit_identifier_length(_mapped(scope, source_name))` **без проверки `RESERVED_FIELD_NAMES`** и сразу сохраняется в `onecdc_name_claims`! Поле 1С вида `мергед_он` / `мerged_on` захватывает служебную колонку `merged_on`.
2. **Коллизия латинских реквизитов 1С со служебными именами**: условие `if base in RESERVED_FIELD_NAMES and source_name != base:` пропускает латинские реквизиты 1С с теми же именами, потому что `DataReader` и `DBWriter` прогоняют свои служебные поля через общий `map_field_name`. Пользовательское поле `is_deleted_or_empty` или `exchange_message_no` перезаписывается парсером, а `merged_on` / `inserted_on` конфликтует со служебными штампами времени `dbmerge`.
3. **Пустой идентификатор `""` на именах из мягких/твёрдых знаков (`'Ь'`, `'Ъ'`)**: в `_TRANSLIT_TABLE` буквы `ь`/`Ь`/`ъ`/`Ъ` отображаются в пустую строку `''`. Если реквизит 1С назван `'Ь'`, `'Ъ'` или `'ЬЪ'`, `_transliterate_1c_name` возвращает `''`, и ни `prefetch()`, ни `_candidates()` не проверяют непустоту идентификатора! Пустая строка `""` навсегда записывается в `onecdc_name_claims`, после чего `DBWriter.save()` падает внутри `dbmerge` с `sqlalchemy.exc.ArgumentError: Column must be constructed with a non-blank name` **вне** блока `_parse_data_entries` — `PARSE_FAILURE_LIMIT` не срабатывает, и план обмена встаёт навсегда.
4. **Гонка потоков при итерации `self._claims.items()`**: `prefetch()` обходит `self._claims.items()` **без `self._lock`**, пока фоновые потоки `full_load` модифицируют `self._claims` под `self._lock`, вызывая `RuntimeError: dictionary changed size during iteration`.

#### Доказательства
- [name_mapper.py](file:///J:/onecdc/src/onecdc/name_mapper.py#L28-L47) — `'ь': '', 'ъ': '', 'Ь': '', 'Ъ': ''`, отсутствие fallback при пустом результате `_transliterate_1c_name`.
- [name_mapper.py](file:///J:/onecdc/src/onecdc/name_mapper.py#L99-L106) vs [name_mapper.py](file:///J:/onecdc/src/onecdc/name_mapper.py#L198-L209) — расхождение логики `_candidates` и `prefetch` и чтение `self._claims.items()` без блокировки.

#### Как нашли / Верификация
Сравнение путей генерации имён в `NameMapper` (`_candidates` vs `prefetch`), проверка граничных входов `_TRANSLIT_TABLE` и потокобезопасности `_claims` (объединено с подтверждёнными пунктами `#17`, `#18` внешнего аудита).

#### Описание теста
1. Вызвать `mapper.prefetch(field_scope('Catalog_Тест'), ['мerged_on', 'merged_on', 'Ь', 'Ъ'])`. Убедиться, что ни один выданный идентификатор не входит в `RESERVED_FIELD_NAMES` и не является пустой строкой `""` (для `'Ь'` и `'Ъ'` выдаются валидные непустые хэш-имена вида `f_<hash8>`), а `DBWriter.save()` успешно создаёт таблицу и сохраняет запись.
2. Параллельный запуск `prefetch()` и `map_field_name()` в разных потоках не вызывает `RuntimeError`.

#### Предложение по улучшению
1. Если результат `_mapped(scope, source_name)` пуст (или начинается с недопустимого для некавычечного/пустого идентификатора состояния — пустая строка `""`), подставлять детерминированную непустую основу `f"field_{_short_hash(source_name)}"` (или `f"obj_{_short_hash(source_name)}"`). Также при загрузке уже существующих записей из `onecdc_name_claims` игнорировать/перевыпускать битые пустые `target_name == ""`.
2. Не смешивать служебные колонки библиотеки (`is_deleted_or_empty`, `exchange_message_no`, `merged_on`, `inserted_on`) со словарём пользовательских полей 1С в `map_field_name`: в `NameMapper` для любой области `field:*` **безусловно** уводить в хэш любое совпадение с `RESERVED_FIELD_NAMES` (и в `_candidates`, и в `prefetch` через общую функцию `_first_candidate(scope, source_name)`).
3. Защитить работу с `self._claims` в `prefetch()` мьютексом `self._lock` (в связке с **PERF-03**).

#### Критерии приемки исправлений
- `prefetch()` и `map_field_name()` всегда возвращают идентичные непустые идентификаторы, никогда не выдавая имена из `RESERVED_FIELD_NAMES` пользовательским полям 1С.
- Реквизиты с именами `'Ь'`, `'Ъ'`, `'merged_on'`, `'мerged_on'` успешно реплицируются через `DBWriter.save()`.

---

### [F-05] Отсутствие проверки OData-корня на `/$metadata` (потеря `deleted-entry` с 1-го же цикла и остальных изменений за 3 цикла) и падение `AttributeError` при нескольких `<Schema>`

- **Критичность**: **High** (мгновенная безвозвратная потеря удалений в 1-м же цикле CDC и потеря остальных изменений за 3 цикла; наш аудит + подтверждённый пункт `#10` внешнего отчёта)
- **Затронутые модули**: [metadata_reader.py](file:///J:/onecdc/src/onecdc/metadata_reader.py#L525-L590), [change_reader.py](file:///J:/onecdc/src/onecdc/change_reader.py#L146-L162).

#### Находка
1. **Доверие любому XML/XHTML с HTTP 200 на `/$metadata`**: в отличие от чтения данных (`parse_odata`), `MetadataReader._fetch_and_parse_metadata()` вызывает напрямую `xmltodict.parse(response.text)` и цепочку `.get(...) or {}`:
   - если обратный прокси, SSO или веб-шлюз вернул на `GET /$metadata` страницу обслуживания/авторизации с кодом `200 OK` и валидным XHTML (`<html><body>Maintenance</body></html>`), метод возвращает пустой словарь `{}`, и `get_metadata()` сохраняет **`self.data = {}`, `self.is_loaded = True`** без исключения!
   - **Потеря удалений уже на 1-м цикле**: когда следующий запрос `SelectChanges` проходит к 1С и возвращает пакет с удалениями (`at:deleted-entry`), `ChangeReader._read_deletions()` ([change_reader.py](file:///J:/onecdc/src/onecdc/change_reader.py#L153-L158)) видит, что `get_metadata()` не выбросил исключения (`_refresh_failed == False`), а объекта нет в пустом `self.data`, поэтому **не добавляет объект в `failed_objects`**, молча пропускает `deleted-entry` и **немедленно подтверждает пакет в 1С на первом же цикле**! Обычные записи (`entry`) при пустом `self.data` теряются через `PARSE_FAILURE_LIMIT = 3` цикла с `CHANGES LOST`.
   - кроме того, ответ `/$metadata` читается через `requests.get` без потокового лимита `read_within_limit`.
2. **Падение `AttributeError` при нескольких элементах `<Schema>` в EDMX**: в `force_list` не включён `'Schema'`. Когда платформа 1С добавляет в `<edmx:DataServices>` вторую схему `<Schema Namespace="UnavailableEntities">` (упомянутую в [DESIGN.md](file:///J:/onecdc/DESIGN.md#L1619-L1623)), `metadata_schema` оказывается списком `list`, и `metadata_schema.get('EntityType')` падает с `AttributeError: 'list' object has no attribute 'get'`.

#### Доказательства
- [metadata_reader.py](file:///J:/onecdc/src/onecdc/metadata_reader.py#L536-L543) — отсутствие проверки `edmx:Edmx` / `edmx:DataServices` / `Schema` и отсутствие `'Schema'` в `force_list`.
- [change_reader.py](file:///J:/onecdc/src/onecdc/change_reader.py#L153-L158) — пропуск `deleted-entry` без записи в `failed_objects` при `_refresh_failed == False` и пустом `self.data`.

#### Как нашли / Верификация
Сверка всех HTTP-точек входа с `parse_odata` и трассировка `ChangeReader._read_deletions()` при пустом `metadata.data` (дополнено подтверждённым сценарием 1-цикловой потери удалений из `#10` внешнего отчёта).

#### Описание теста
1. Вернуть на `GET /$metadata` HTTP 200 с `GATEWAY_PAGE` (`<html><body>Maintenance</body></html>`), а на `SelectChanges` — валидный пакет с `at:deleted-entry` и `entry`. Проверить, что `get_metadata()` выбрасывает `ODataFormatError`, не перезаписывает предыдущий `self.data`, пакет **не подтверждается** ни на 1-м, ни на 3-м цикле.
2. Передать EDMX с двумя блоками `<Schema Namespace="StandardODATA">` и `<Schema Namespace="UnavailableEntities">` — метаданные успешно разбираются без `AttributeError`.

#### Предложение по улучшению
1. Читать `/$metadata` через `read_within_limit` (с достаточным потолком, например `max_response_bytes`) и разбирать через `parse_odata(body, 'edmx:Edmx', '$metadata', force_list=('Schema', 'Property', 'PropertyRef', 'ComplexType', 'EntityType'))`.
2. Требовать наличия `edmx:DataServices` и непустого списка `Schema` (при отсутствии — `ODataFormatError`); обходить все элементы `schemas` списком.

#### Критерии приемки исправлений
- Любой не-EDMX ответ с кодом 200 на `/$metadata` возбуждает `ODataFormatError`, сохраняя прежний снимок `self.data` нетронутым и исключая потерю `deleted-entry` и `entry`.
- EDMX с несколькими `<Schema>` обрабатывается без ошибок.

---

### [F-06] Несовместимость пустого `ONECDC_DB_SCHEMA=` (из `.env.example`) с `request_full_load` и витринами, а также расхождение схемы по умолчанию при `current_schema() != 'public'`

- **Критичность**: **High** (отказ CLI-команд управления и рассинхронизация схем репликатора и витрин)
- **Затронутые модули**: [.env.example](file:///J:/onecdc/.env.example#L15-L20), [metadata_reader.py](file:///J:/onecdc/src/onecdc/metadata_reader.py#L60-L68), [config/runner.py](file:///J:/onecdc/config/runner.py#L97-L102), [config/runner_marts.py](file:///J:/onecdc/config/runner_marts.py#L55-L72), [zakazy_klientov.py](file:///J:/onecdc/config/handlers/zakazy_klientov.py#L109-L168), [zakazy_klientov_grouped.py](file:///J:/onecdc/config/handlers/zakazy_klientov_grouped.py#L186-L240), [__main__.py](file:///J:/onecdc/src/onecdc/__main__.py#L72-L73).

#### Находка
1. **Пустая строка `ONECDC_DB_SCHEMA=""`**: шаблон [.env.example](file:///J:/onecdc/.env.example#L19) задаёт `ONECDC_DB_SCHEMA=`, что при `--env-file .env` передаёт в процесс `""`. `Replicator` нормализует `"" -> None`, но:
   - `onecdc.request_full_load(..., schema="")` (`runner --full-load`) ищет таблицу в схеме с пустым именем `""` и падает с `FullLoadRequestError('Нет реестра объектов...')`;
   - `config/runner_marts.py` передаёт `schema=""` в `MergeTracker(engine, schema="")`, который пытается выполнить `CREATE SCHEMA ""` и падает с `ProgrammingError: zero-length delimited identifier`;
   - `ONECDC_ODATA_USER=" "` (пробел в `.env`) включает Basic Auth с именем `" "` вместо анонимного подключения.
2. **Жёсткая подстановка `'public'` в витринах при `schema=None`**: если `ONECDC_DB_SCHEMA` не задана, а `search_path` пользователя ведёт в собственную схему (типовая настройка PostgreSQL 15+), `Replicator` и `dbmerge` работают в `current_schema()`, а SQL-шаблоны всех обработчиков `ZakazyKlientov*` подставляют `context.destination[0] or 'public'`, обращаясь к `public`.

#### Доказательства
- [metadata_reader.py](file:///J:/onecdc/src/onecdc/metadata_reader.py#L60-L68) — отсутствие `_check_db_schema(schema)` в `request_full_load`.
- [config/runner_marts.py](file:///J:/onecdc/config/runner_marts.py#L55-L66) — передача сырого `os.environ.get('ONECDC_DB_SCHEMA')` в `MergeTracker`.
- [zakazy_klientov.py](file:///J:/onecdc/config/handlers/zakazy_klientov.py#L113) — `context.destination[0] or 'public'`.

#### Как нашли / Верификация
Сквозная трассировка переменных `.env.example` через все CLI-скрипты и `dbmerge.MergeTracker._ensure_schema`.

#### Описание теста
1. С `ONECDC_DB_SCHEMA=""` и `ONECDC_ODATA_USER="  "` запустить `Replicator`, затем `request_full_load(engine, schema="")` и `runner_marts.main()` — оба вызова обязаны работать в схеме по умолчанию без ошибок.
2. С `search_path = custom_schema` и `ONECDC_DB_SCHEMA` не заданной запустить `Replicator` и `ZakazyKlientov(..., schema=None).run_once(rebuild=True)` — витрина создаётся и читает данные в `custom_schema`.

#### Предложение по улучшению
1. Вызывать `schema = _check_db_schema(schema)` в начале `request_full_load()`.
2. Нормализовать `.strip() or None` для необязательных переменных окружения в `runner.py`, `runner_marts.py`, `examples/*.py`, `config/handlers/*.py` и `__main__.py`.
3. В обработчиках витрин при `schema is None` разрешать фактическую схему через `SELECT current_schema()` при инициализации.

#### Критерии приемки исправлений
- Штатный `.env.example` работает без ошибок во всех точках входа; при нестандартном `search_path` репликатор и витрины используют одну и ту же `current_schema()`.

---

### [F-07] Перезапись обработчиков `SIGTERM`/`SIGINT` в `config/runner.py` блокирует прерывание `full_load` между страницами и создаёт гонку потери сигнала на старте

- **Критичность**: **High** (зависание контейнера до `SIGKILL` посреди merge при `docker stop` или `runner --restart`)
- **Затронутые модули**: [config/runner.py](file:///J:/onecdc/config/runner.py#L144-L162), [stop_signal.py](file:///J:/onecdc/src/onecdc/stop_signal.py#L54-L82), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L2248-L2251), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L2368-L2372).

#### Находка
`config/runner.py` на строках 150–151 перезаписывает `signal.SIGTERM`/`SIGINT` функцией `stop_all`, затирая `onecdc.stop_signal.handle_stop_signal`. Из-за этого процессный флаг `_stop_requested` остаётся `False`:
1. В режиме `runner.py` «только `FullLoadCron` без цикла CDC» `replicator._stop_signal` равен `None`, поэтому `Replicator._check_not_stopping()` между страницами **никогда не видит запрос остановки** — многочасовая выгрузка игнорирует `SIGTERM` вплоть до `SIGKILL`.
2. Даже с циклом CDC сигнал, пришедший до того, как поток `ThreadPoolExecutor` вошёл в `run_forever` и создал `StopSignal()`, теряется навсегда.

#### Доказательства
- [config/runner.py](file:///J:/onecdc/config/runner.py#L144-L152) vs [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L2368-L2370).

#### Как нашли / Верификация
Трассировка доставки `SIGTERM` от `docker-supervisor.py` до `_check_not_stopping()`.

#### Описание теста
Запустить `FullLoadCron` на `Replicator` без `run_forever()`, во время 1-й страницы вызвать `stop_all(signal.SIGTERM, None)` — на границе 1-й страницы обязан возбудиться `FullLoadStopped`. То же — при вызове `stop_all` до старта рабочих потоков `ThreadPoolExecutor`.

#### Предложение по улучшению
Добавить в `Replicator` собственный флаг экземпляра `self._stop_requested = True` (взводимый в `replicator.request_stop()` и проверяемый в `_check_not_stopping()`), а в `stop_all()` в `config/runner.py` дополнительно взводить процессный сигнал остановки `onecdc.stop_signal` (`handle_stop_signal` / публичный `request_process_stop()`).

#### Критерии приемки исправлений
- `SIGTERM` / `runner --restart` останавливает активную выгрузку на ближайшей границе страницы во всех режимах `RUNNABLES` и не теряется на старте процесса.

---

### [F-09] Алгоритмические и граничные дефекты оконной выгрузки (`start <= oldest`, незащищённый `read_date_bound`, `OverflowError` дат возле `0001-01-01`/`9999-12-31`, каскад OOM и деградация от `502/503/504`)

- **Критичность**: **High** (квадратичное замедление, аварийные падения `full_load` и лишние OOM на сервере 1С; наш аудит + подтверждённые пункты `#23`, `#25` внешнего отчёта)
- **Затронутые модули**: [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L148-L169), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1715-L1796), [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L481-L515), [common_functions.py](file:///J:/onecdc/src/onecdc/common_functions.py#L401-L413).

#### Находка
1. **Отключение дробления окна при `start <= oldest`**: в `walk()` ([replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1740-L1744)) условие `last = not up and oldest is not None and start <= oldest` передаёт `max_pages=None`. Если вся история крупного объекта укладывается в ≤30 дней (или первый месяц содержит массивный ввод начальных остатков), окно `30` дней не дробится на `10 → 3 → 1` день, деградируя к квадратичному `$skip` на сотнях тысяч строк.
2. **Неперехваченный и не ограниченный по памяти `read_date_bound` (и `raise_for_status`)**: после отказа 1С на полном объекте `_load_by_windows` вызывает `reader.read_date_bound()` без `try/except`, без `$select=<date_field>` и через обычный `requests.get` в обход `_get_within_limit` (`max_response_bytes`). Тот же HTTP 500 или гигантский ответ роняет весь прогон вместо штатного перехода к probing от `datetime.now()`. Дополнительно в `common_functions.raise_for_status()` ([common_functions.py](file:///J:/onecdc/src/onecdc/common_functions.py#L406)) обращение к `response.text` на ответах с `stream=True` при HTTP `4xx/5xx` вычитывает в память всё тело ошибки без ограничения размера до обрезки `MAX_ERROR_BODY_CHARS = 500`.
3. **`OverflowError: date value out of range` возле пустой даты 1С `0001-01-01` и `9999-12-31`**: в 1С пустая дата хранится как `0001-01-01T00:00:00` (`datetime.min`) и массово встречается у черновиков и корректировочных записей. Когда `walk()` в `_load_by_windows` шагает вниз и `cursor` оказывается в январе `0001` года (например, `0001-01-15`), вычисление `cursor - timedelta(days=30)` ([replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1738)) падает с `OverflowError: date value out of range`! Аналогичный `OverflowError` возникает при `up=True` и `cursor + span` возле `9999-12-31`.
4. **Каскад гарантированных HTTP 500 OOM каждые 3 пустых дня после сужения `window_days = 1`**: на годовом разрыве истории перед тяжёлым архивом каждые `3` пустых однодневных окна вызывают открытый хвост `read((None, cursor), max_pages=None)`, провоцируя >120 повторных OOM на сервере 1С за один пустой год.
5. **Необратимая деградация от транзиентных `502 / 503 / 504`**: `_page_too_heavy(exc)` трактует шлюзовые ошибки `502/503/504` (`nodes-502.html`) как тяжесть страницы, навсегда зажимая `_full_load_page_limit` и `window_days` до `1`.

#### Доказательства
- [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1737-L1744) — `cursor - span` без зажатия к `datetime.min` и `max_pages=None if last or narrowest`.
- [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1774-L1782) и [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L494) — `read_date_bound` без `try/except`, `$select` и `_get_within_limit`.
- [common_functions.py](file:///J:/onecdc/src/onecdc/common_functions.py#L406) — `response.text` без лимита байт на `stream=True` при ошибке.

#### Как нашли / Верификация
Симуляция автомата `walk()` на граничных датах (`0001-01-01`, `9999-12-31`, короткий плотный интервал, дыры в истории) и проверка всех вызовов `requests.get` на соблюдение `max_response_bytes`.

#### Описание теста
1. Документ с записями на `0001-01-01T00:00:00` и `2026-12-01`: обход `_load_by_windows` вниз до `0001-01-01` должен зажимать нижнюю границу к `datetime.min` и завершаться штатно без `OverflowError`.
2. Плотный 15-дневный объект (25 страниц): `_load_by_windows` дробит окно до `1` дня вместо чтения 25 страниц одним 30-дневным окном.
3. Ошибка 500 или превышение `max_response_bytes` в `read_date_bound`: `full_load` перехватывает сбой и продолжает выгрузку окнами; в `raise_for_status` при `stream=True` читается не более первых нескольких КБ тела ошибки.
4. Ответы `502/503/504` ретраятся с короткой паузой без опускания `_full_load_page_limit` и `window_days`.

#### Предложение по улучшению
1. В `walk()` заменить `max_pages=None if last or narrowest` на `max_pages=None if narrowest else FULL_LOAD_PARTITION_MAX_PAGES`, а арифметику границ `cursor - span` / `cursor + span` защитить насыщением на `datetime.min` / `datetime.max` (завершая обход после чтения окна, упёршегося в `datetime.min`/`datetime.max`).
2. Перевести `read_date_bound` на `_get_within_limit` с параметром `$select=<date_field>`, обернув его вызов в `_load_by_windows` в `try/except`; в `raise_for_status` читать ограниченное превью потока ошибок (например, до `8192` байт), закрывая `response`.
3. Не повторять открытый хвост `(-inf, cursor)`, если он уже падал с `_page_too_heavy`, расширяя шаг проб на серии пустых окон; отделить `502/503/504` от `_page_too_heavy`.

#### Критерии приемки исправлений
- Наличие записей с пустой датой `0001-01-01`, сбой `read_date_bound`, плотный короткий период или кратковременный `502` не роняют и не деградируют `full_load`.

---

### [F-19] Отсутствие проверок `self._is_cdc` в `DataReader._get_register_records` искажает движения подчинённого регистра или стопорит план обмена мимо `PARSE_FAILURE_LIMIT`

- **Критичность**: **High** (порча движений регистра фиктивной строкой `LineNumber=0`, вечная блокировка плана обмена на `NoKeyError` или молчаливая потеря удаления набора; подтверждённая находка `#09` внешнего отчёта)
- **Затронутый модуль**: [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L1030-L1065).

#### Находка
В методе `DataReader._get_register_records()` проверка корректности структуры `RecordSet` на строке 1040 использует условие `if (self._is_cdc or self.full_load_target) and ...`, однако **три соседние проверки на строках 1031, 1049 и 1061 проверяют только `if self.full_load_target and ...`, полностью отключаясь в режиме CDC (`self._is_cdc == True`, `self.full_load_target is None`)**! Это приводит к трём тяжёлым отказам при неполном или некорректном XML-элементе подчинённого регистратора регистра в пакете `SelectChanges`:

1. **Замена реальных движений битой строкой `LineNumber = 0` (строка 1031)**: если у подчинённого регистра (`metadata.object_key` непуст) в `<m:properties>` отсутствует `<d:RecordSet>`, в CDC исключение `missing RecordSet` не бросается — парсер проваливается в ветку независимого регистра, создаёт плоскую строку с `Recorder` из шапки, дефолтным `LineNumber = 0` и обнулёнными в `0` ресурсами (`_zero_empty_numerics`). При сохранении с `object_key=['Recorder']` `dbmerge` **помечает удалёнными все настоящие строки движений `LineNumber = 1..k` этого документа**, записывает фантомную строку `LineNumber = 0` с нулевыми суммами и **подтверждает пакет в 1С**!
2. **Вечная остановка всего плана обмена мимо `PARSE_FAILURE_LIMIT` (строка 1049)**: если пришёл непустой `RecordSet`, но на уровне `entry` и строк отсутствует поле регистратора (или отсутствует парный `Recorder_Type` у составного регистратора), проверка `missing recorder in RecordSet` в CDC пропущена, строки добавляются в `DataObject` с `Recorder = None` (вне `failed_objects`!), после чего `DBWriter.save()` падает внутри `dbmerge` с `NoKeyError`. Поскольку ошибка происходит на фазе записи в БД, счётчик `_parse_failures` не увеличивается и весь узел обмена застревает навечно.
3. **Молчаливая потеря удаления движений с 1-й же попытки (строка 1061)**: если пришёл пустой `RecordSet` (распроведение документа) без регистратора, `_make_deleted_register_record` возвращает `None`, проверка `if self.full_load_target and deleted_record is None:` пропускается, `failed_objects` остаётся пуст, и пакет немедленно подтверждается в 1С без удаления старых движений документа в БД.

#### Доказательства
- [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L1030-L1064):
  ```python
  if RECORD_SET_FIELD not in properties:
      if self.full_load_target and self._object_metadata[object_name].object_key:
          raise ValueError('missing RecordSet')
  ...
      if self.full_load_target and not any(recorder_fields.get(f) for f in RECORDER_FIELDS):
          raise ValueError('missing recorder in RecordSet')
  ...
      if self.full_load_target and deleted_record is None:
          raise ValueError('missing recorder in empty RecordSet')
  ```

#### Как нашли / Верификация
Верификация находки `#09` внешнего отчёта построчной проверкой `DataReader._get_register_records` и обработчика ошибок `_parse_data_entries` в `ChangeReader` / `DataReader`. Полностью подтверждено.

#### Описание теста
Подать в `ChangeReader` три пакета CDC для подчинённого `AccumulationRegister_Продажи`: (а) `entry` с `Recorder_Key`, но без `<d:RecordSet>`; (б) `entry` с непустым `<d:RecordSet>`, но без `Recorder_Key`; (в) `entry` с пустым `<d:RecordSet/>` без `Recorder_Key` (и отдельно — составной регистратор с `Recorder`, но без `Recorder_Type`). Во всех случаях `AccumulationRegister_Продажи` обязан попасть в `changes.data.failed_objects`, существующие движения в БД не должны затираться, а пакет обязан удерживаться от подтверждения `PARSE_FAILURE_LIMIT` циклов (и заказывать `full_load` при `automatic_full_load=True`).

#### Предложение по улучшению
1. Заменить `if self.full_load_target` на `if (self._is_cdc or self.full_load_target)` во всех трёх проверках в `_get_register_records` (строки 1031, 1049, 1061).
2. На строке 1049 проверять заполненность **всех** ключевых колонок `self._object_metadata[object_name].object_key` (чтобы для составного регистратора требовались оба поля `Recorder` и `Recorder_Type`, аналогично `_make_deleted_register_record`), а также непустоту этих значений в каждой собранной строке `row` перед `self._add_records`.

#### Критерии приемки исправлений
- Любой некорректный `entry` подчинённого регистра в CDC попадает в `failed_objects`, не портит целевую таблицу и штатно проходит через механизм `PARSE_FAILURE_LIMIT` + `automatic_full_load`.

---

### [F-20] Документированный режим автообнаружения узла обмена (`queue_guid=""`) недостижим через `Replicator.run_once()`, `run_forever()` и CLI

- **Критичность**: **High** (полная неработоспособность задокументированного в `README.md` и `.env.example` сценария первичного запуска без `ONECDC_QUEUE_GUID`; подтверждённая находка `#13` внешнего отчёта)
- **Затронутые модули**: [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L851-L853), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L905-L936), [change_reader.py](file:///J:/onecdc/src/onecdc/change_reader.py#L72-L108), [.env.example](file:///J:/onecdc/.env.example#L10-L12).

#### Находка
В [README.md](file:///J:/onecdc/README.md#L126-L130) и [.env.example](file:///J:/onecdc/.env.example#L10-L12) пользователям прямо предписано: *«Оставьте `ONECDC_QUEUE_GUID` пустым при первом запуске — `onecdc` опросит план обмена в 1С и покажет в ошибке список доступных узлов с их `Ref_Key`»*. Этот механизм реализован в `ChangeReader._raise_no_queue_guid()`.

Однако в `Replicator.__init__()` ([replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L851-L852)) строка аренды в `onecdc_exchange_nodes` создаётся **только при непустом `self._queue_guid`**:
```python
if self._queue_guid:
    self._node_lease.ensure_row(self._queue_guid, exchange_name=self._exchange_name)
```
А при вызове `replicator.run_once()` (и из `run_forever()`, и из `python -m onecdc`, и из `config/runner.py`) **до** обращения к `self.changes.read_changes()` вызывается `if not self._claim_node(): return`! Метод `_node_lease.acquire("")` выполняет `UPDATE onecdc_exchange_nodes ... WHERE queue_guid = ''`, обновляет **0 строк** (так как строка `''` не создавалась), возвращает `False`, пишет в лог вводящее в заблуждение сообщение:
`INFO: Exchange node  is being read by ?, skipping this cycle`
и завершает цикл (в `mode=loop` — висит в бесконечном цикле ничегонеделания, никогда не обращаясь к 1С и не выводя список узлов!). Дефект оставался незамеченным потому, что тест [test_config_validation.py](file:///J:/onecdc/tests/test_config_validation.py#L78) вызывал напрямую `rep.changes.read_changes()`, минуя `rep.run_once()`.

#### Доказательства
- [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L851-L853) vs [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L911-L912) и [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L927-L936).

#### Как нашли / Верификация
Верификация находки `#13` внешнего отчёта трассировкой `Replicator(queue_guid="") -> run_once()`. Полностью подтверждено.

#### Описание теста
Создать `rep = Replicator(..., exchange_name="ПланОбмена", queue_guid="")` и вызвать `rep.run_once()` (с замоканным ответом списка узлов плана обмена 1С). Вызов `rep.run_once()` обязан выбросить `ValueError` со списком доступных `Ref_Key` узлов плана обмена, не создавая мусорных строк в `onecdc_exchange_nodes` (сейчас `run_once()` молча возвращает `None` без единого запроса к 1С!).

#### Предложение по улучшению
В начале `Replicator.run_once()` сразу после `self._check_changes_are_configured()` добавить проверку:
```python
if not self._queue_guid:
    self.changes._raise_no_queue_guid()
```
Это не требует аренды узла (метод только делает `GET /ExchangePlan_<Имя>` без `SelectChanges`), не создаёт пустую строку в `onecdc_exchange_nodes` и сразу выдаёт пользователю обещанную подсказку во всех режимах запуска (`run_once`, `run_forever`, CLI, Docker).

#### Критерии приемки исправлений
- `rep.run_once()`, `rep.run_forever()` и CLI `onecdc` при заданном `exchange_name` и пустом `queue_guid` немедленно обращаются к плану обмена 1С и выводят список доступных узлов с их `Ref_Key`.

---

### [F-21] Схема временных таблиц `db_temp_schema` (`ONECDC_DB_TEMP_SCHEMA`) никогда не создаётся автоматически, ломая первую полную выгрузку на чистой БД

- **Критичность**: **High** (гарантированный отказ `full_load` при следовании официальным примерам `README.md` и `docker-compose.yml` на новой базе; подтверждённая находка `#14` внешнего отчёта)
- **Затронутые модули**: [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L764-L766), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1895-L1905), [README.md](file:///J:/onecdc/README.md#L69), [docker-compose.yml](file:///J:/onecdc/docker-compose.yml#L22).

#### Находка
Для основной схемы `db_schema` конструктор `Replicator.__init__()` вызывает `_check_create_schema(self.engine, db_schema)` (`CREATE SCHEMA IF NOT EXISTS ...`), но строкой ниже для `db_temp_schema` вызывает только валидатор идентификатора `_check_db_schema(db_temp_schema)` **без создания схемы в БД**:
```python
self.db_schema = _check_create_schema(self.engine, db_schema)
self.db_temp_schema = _check_db_schema(db_temp_schema)
```
При этом во всех официальных примерах быстрого старта ([README.md](file:///J:/onecdc/README.md#L69), [docker-compose.yml](file:///J:/onecdc/docker-compose.yml#L22), [.env.example](file:///J:/onecdc/.env.example#L22)) прописано `ONECDC_DB_TEMP_SCHEMA=onecdc_tmp` без каких-либо инструкций создавать эту схему вручную. На чистой БД циклы CDC работают успешно (обычные `TEMPORARY`-таблицы `dbmerge` при `db_temp_schema` используют схему только если она существует, либо падают при `temp_schema`), а первая же полная выгрузка `full_load(mark_missing=True)` падает в `FullLoadKeys.__enter__()` с `psycopg2.errors.InvalidSchemaName: schema "onecdc_tmp" does not exist` (в тесте [test_temp_schema.py](file:///J:/onecdc/tests/test_temp_schema.py#L33) схема создавалась фикстурой заранее, что скрыло дефект).

#### Доказательства
- [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L764-L765) — `_check_db_schema` вместо `_check_create_schema`.

#### Как нашли / Верификация
Верификация находки `#14` внешнего отчёта по `Replicator.__init__`, `DBWriter`, `FullLoadKeys` и `test_temp_schema.py`. Полностью подтверждено.

#### Описание теста
Сгенерировать случайное имя несуществующей схемы `tmp_schema = f"onecdc_tmp_{uuid4().hex[:8]}"`, создать `Replicator(..., db_temp_schema=tmp_schema)` без предварительного `CREATE SCHEMA` и выполнить `rep.full_load("Catalog_Тест")` (и `rep.run_once()`). Оба вызова обязаны создать схему `tmp_schema` автоматически и завершиться без `InvalidSchemaName`.

#### Предложение по улучшению
Вызывать `_check_create_schema(self.engine, db_temp_schema)` в `Replicator.__init__()` (и в `DBWriter.__init__()` при прямом использовании `DBWriter(..., temp_schema=...)` без `Replicator`, учитывая, что `dbmerge(..., temp_schema=self.temp_schema)` создаёт там staging-таблицы и во время обычного CDC!).

#### Критерии приемки исправлений
- Запуск `Replicator` и `DBWriter` с новым именем `db_temp_schema` на чистой БД автоматически создаёт схему `CREATE SCHEMA IF NOT EXISTS` и успешно проводит как CDC, так и `full_load`.

---

### [F-22] Усечение значимых пробелов в строках и строковых ключах (`strip_whitespace=True`) и потеря типизированных пустых скаляров `<d:Code m:type="Edm.String"/>`

- **Критичность**: **Medium–High** (искажение строковых данных 1С, склейка строковых первичных ключей независимых регистров сведений и пропуск обнуления полей с `m:type`; подтверждённые находки `#11`, `#12` внешнего отчёта)
- **Затронутые модули**: [common_functions.py](file:///J:/onecdc/src/onecdc/common_functions.py#L397), [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L195-L221), [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L844-L849), [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L1040-L1043).

#### Находка
1. **Неявный `strip_whitespace=True` в `xmltodict.parse()`**: функция `parse_odata()` ([common_functions.py](file:///J:/onecdc/src/onecdc/common_functions.py#L397)) вызывает `xmltodict.parse(body, force_list=force_list)` с параметром по умолчанию `strip_whitespace=True` (проверено по коду `xmltodict 1.1.1`: применяется `data = data.strip()`, а пустой после `.strip()` текст превращается в `None`). В результате:
   - у всех строковых полей 1С (`Наименование`, `Комментарий`, `Код`, префиксы/суффиксы печатных форм, разделители `" - "`) молча обрезаются ведущие и завершающие пробелы, а строка из одних пробелов `"   "` превращается в `NULL` (или `""` в ключе);
   - если у независимого регистра сведений измерение имеет тип `Edm.String`, записи с ключами `"A"`, `"A "` и `" A"` склеиваются в один первичный ключ `"A"`, вызывая перезапись или падение пачки на уникальном индексе.
2. **Нераспознавание пустых элементов с атрибутом `m:type` в `_scalar_property_value()`**: когда 1С или шлюз отдаёт пустое строковое свойство с указанием типа `<d:Code m:type="Edm.String"/>` (или `<d:Description m:type="Edm.String"></d:Description>`), `xmltodict` возвращает словарь `{'@m:type': 'Edm.String'}` без `#text` и без `@m:null`. В `_scalar_property_value()` ([data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L214-L221)) такой словарь не попадает ни в одну ветку и возвращает **`(False, None)`** («это не скаляр»)! Следствия:
   - поле полностью исключается из словаря записи `fields` (если это единственный объект в пачке, колонка вообще не попадает в `UPDATE`, и в PostgreSQL **остаётся старое непустое значение `Code`**, хотя в 1С поле очистили!);
   - дальше `_get_record_table_parts()` принимает `{'@m:type': 'Edm.String'}` за неизвестную табличную часть и вызывает `parse_object_full_name('Edm.String')`, засоряя лог ложными `ERROR: Cannot parse object name 'Edm.String'`.

#### Доказательства
- [common_functions.py](file:///J:/onecdc/src/onecdc/common_functions.py#L397) — `xmltodict.parse(body, force_list=force_list)` без `strip_whitespace=False`.
- [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L214-L221):
  ```python
  if isinstance(value, dict):
      if str(value.get('@m:type', '')).startswith('Collection('):
          return False, None
      if value.get('@m:null') == 'true' or value.get('@xsi:nil') == 'true':
          return True, None
      if '#text' in value:
          return True, value['#text']
  return False, None
  ```

#### Как нашли / Верификация
Верификация находок `#11` и `#12` внешнего отчёта по исходному коду `xmltodict 1.1.1` и `data_reader.py`. При верификации `#11` выявлен важный технический нюанс: простое включение `strip_whitespace=False` сохраняет межэлементные переносы строк/отступы `'\n\t'` в `#text` у вложенных коллекций (`<d:RecordSet>\n\t<d:element>...</d:element>\n</d:RecordSet>`) и в датах/числах/GUID, поэтому проверки контейнеров коллекций `record_set.get('#text')` ([data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L846), [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L1041)) обязаны проверять `(container.get('#text') or '').strip() != ''`, а нестроковые конвертеры (`UUID`, числа, даты, булевы) — применять `.strip()` точечно!

#### Описание теста
1. Разобрать XML записи справочника со значениями `<d:Description>  Текст с пробелами  </d:Description>`, `<d:Comment>   </d:Comment>` и `<d:Code m:type="Edm.String"/>`, обрамлённый форматирующими переносами строк и табуляцией между тегами `<entry>`, `<m:properties>` и `<d:RecordSet>`. Проверить: `Description == '  Текст с пробелами  '`, `Comment == '   '`, `'Code' in record` (`None` / пустое значение, обновляющее старое `'001'` в БД, без `ERROR` в `parse_object_full_name`), а `RecordSet` с отступами разбирается без `invalid RecordSet`.
2. Прогнать все записанные фикстуры `tests/responses/` с `strip_whitespace=False` — все даты, числа, булевы поля и `UUID` разбираются без регрессий.

#### Предложение по улучшению
1. В `parse_odata()` передавать `strip_whitespace=False` в `xmltodict.parse(...)`.
2. В проверках коллекций ТЧ и `RecordSet` (`data_reader.py:846, 1041`) заменить `container.get('#text')` на `(container.get('#text') or '').strip()`, а в `DataReader._convert_value()` для всех **нестроковых** типов (`Guid`, `DateTime`, числовые, `Boolean`, `Binary`) применять `value = value.strip()` перед конвертацией (оставляя `String` в точности таким, как прислала 1С; при этом полностью пустой самозакрывающийся `<d:Field/>` в `xmltodict` и при `strip_whitespace=False` остаётся `None`, сохраняя обратную совместимость).
3. В `_scalar_property_value()` для `dict` без `Collection(` и без дочерних элементов `d:*` (например, `{'@m:type': 'Edm.String'}`) возвращать `(True, None)` (либо `(True, '')` для `Edm.String` без `@m:null`), чтобы поле штатно входило в `fields` и не попадало в `_get_record_table_parts`.

#### Критерии приемки исправлений
- Значимые пробелы в строковых реквизитах и строковых ключах 1С сохраняются без искажений; форматирующие пробелы между XML-тегами не ломают разбор коллекций и типизированных полей.
- Пустые свойства вида `<d:Field m:type="Edm.String"/>` распознаются как скаляры, очищают старое значение при `UPDATE` и не вызывают ложных ошибок разбора ТЧ.

---

### [F-08] Повторное (двойное) срабатывание и часовой сдвиг расписания `FullLoadCron` при смешивании `datetime.now()` и `time.monotonic()`

- **Критичность**: **Medium** (дублирование тяжёлых выгрузок 1С и смещение запуска на переходах DST/NTP)
- **Затронутые модули**: [cron_runner.py](file:///J:/onecdc/src/onecdc/cron_runner.py#L105-L124).

#### Находка
`FullLoadCron.run_forever()` вычисляет `next_run = croniter(self.cron, datetime.now()).get_next(datetime)` в наивном локальном времени, но ждёт через `stop.wait((next_run - datetime.now()).total_seconds())` на монотонных часах:
1. Если `sleep` проснулся на 1–10 мс раньше настенного `next_run`, а `run_once()` завершился быстро (`FullLoadBusy` или быстрая ошибка), повторный `croniter(self.cron, datetime.now())` видит `now < next_run`, возвращает **тот же самый тик расписания** и запускает `run_once()` второй раз подряд.
2. Вычитание двух наивных `datetime` игнорирует переходы летнего/зимнего времени (DST), сдвигая ночной запуск на ±1 час.

#### Доказательства
- [cron_runner.py](file:///J:/onecdc/src/onecdc/cron_runner.py#L107-L115).

#### Как нашли / Верификация
Анализ взаимодействия настенных и монотонных часов на границе секунды и смены смещения `TZ`.

#### Описание теста
Сымитировать пробуждение `stop.wait` за 3 мс до `03:00:00.000` и быстрый `run_once()` (<1 мс): убедиться, что тик `03:00` выполняется ровно 1 раз, а следующий `next_run` вычисляется на следующие сутки `03:00:00`.

#### Предложение по улучшению
Работать с timezone-aware временем `now = datetime.now().astimezone()`, досыпать оставшиеся миллисекунды до `next_run` перед вызовом `run_once()` и двигать опорную точку `anchor = max(datetime.now().astimezone(), next_run)` при расчёте следующего запуска.

#### Критерии приемки исправлений
- Каждый тик расписания запускает `run_once()` строго один раз; переходы DST учитываются корректно.

---

### [F-10] Расхождение области чтения 1С и области `mark_missing` для ISO-строк с часовым поясом/микросекундами и `OverflowError` при `date_to = date.max`

- **Критичность**: **Medium** (ложная пометка живых строк удалёнными на границе периода и крэш при `date(9999, 12, 31)`; наш аудит + подтверждённые пункты `#24`, `#25` внешнего отчёта)
- **Затронутый модуль**: [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L472-L498), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L2033-L2124).

#### Находка
1. **Пропуск `str` в `_check_period_bound()`**: строка `if value is None or isinstance(value, str): return value` пропускает строковые даты без нормализации. При передаче `"2025-01-01T10:00:00+03:00"` OData-фильтр молча отбрасывает `+03:00` и читает с `10:00`, а PostgreSQL в `_marking_scope` интерпретирует строку со смещением пояса и помечает удалёнными непрочитанные живые строки! Аналогично расходятся строки с микросекундами (`.500000` усекается в OData, но не в SQL) и чистая дата строкой `date_to="2025-01-31"` (`le T00:00:00` вместо всего дня, как у `date(2025, 1, 31)`).
2. **`OverflowError` при `date_to = date(9999, 12, 31)` (`date.max`)**: и `_marking_scope` ([replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L2083)), и `_build_date_filter` ([replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L2114)) вычисляют `date_to + timedelta(days=1)`, что на верхней допустимой дате `date.max` падает с `OverflowError: date value out of range`.

#### Доказательства
- [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L487-L497), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L2082-L2083), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L2113-L2114).

#### Как нашли / Верификация
Сверка всех ветвей типов `date | datetime | str` и граничного значения `date.max`.

#### Описание теста
Проверить `ValueError` на `date_from="2025-01-01T10:00:00+03:00"`, `"2025-01-01T10:00:00Z"` и `"invalid"`, точное совпадение границ OData и SQL на `"2025-01-01T10:30:45.500000"` и `"2025-01-31"`, а также безошибочную работу при `date_to=date(9999, 12, 31)` (перевод в `<= datetime(9999, 12, 31, 23, 59, 59)`).

#### Предложение по улучшению
1. В `_check_period_bound` парсить `str` через `date.fromisoformat` (для `YYYY-MM-DD`) или `datetime.fromisoformat`, отвергая `tzinfo is not None` и обнуляя `microsecond=0`.
2. Для `date_to == date.max` использовать включительную верхнюю границу `datetime(9999, 12, 31, 23, 59, 59)` (`le` / `<=`) вместо `date_to + timedelta(days=1)`.

#### Критерии приемки исправлений
- `_check_period_bound` возвращает только `None`, `date` или наивный `datetime` с `microsecond == 0`; `date.max` обрабатывается без `OverflowError`.

---

### [F-11] Потеря индекса `ix_<таблица>_merged_on` после смены типа ключевой колонки и двойная полная выгрузка из-за `or key_changed` на первой странице

- **Критичность**: **Medium** (деградация инкремента витрин до Seq Scan и двукратная выгрузка таблицы при смене ключа; наш аудит + подтверждённый пункт `#21` внешнего отчёта)
- **Затронутые модули**: [db_writer.py](file:///J:/onecdc/src/onecdc/db_writer.py#L499-L563), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1166-L1182).

#### Находка
1. `DBWriter._retire_table()` архивирует старую таблицу в `<Таблица>_Old_<хэш>` и переименовывает её индекс `merged_on`, но **не удаляет `table_name` из кэша `self._indexed_tables`** — новая таблица остаётся без индекса `ix_<Таблица>_merged_on` до рестарта процесса.
2. В `Replicator._before_schema_change()` условие `elif object_name in run.processed or key_changed:` заказывает повторный `full_load` даже тогда, когда архивация произошла до записи 1-й страницы текущего полного прогона (`object_name not in run.processed`), заставляя выгружать всю таблицу второй раз подряд.

#### Доказательства
- [db_writer.py](file:///J:/onecdc/src/onecdc/db_writer.py#L504-L509), [db_writer.py](file:///J:/onecdc/src/onecdc/db_writer.py#L540-L563), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1170-L1181).

#### Как нашли / Верификация
Трассировка состояния `_indexed_tables` и `full_load_requested_at` при смене типа PK без перезапуска процесса.

#### Описание теста
Сменить тип PK объекта на живом `DBWriter`, вызвать `save()` и убедиться в наличии `ix_<Таблица>_merged_on` через `inspect(engine).get_indexes(...)`, а также в снятии `full_load_is_required` за один полный прогон.

#### Предложение по улучшению
Добавить `self._indexed_tables.discard(table_name)` в `_retire_table()` и убрать `or key_changed` из ветки `elif object_name in run.processed:` в `_before_schema_change()`.

#### Критерии приемки исправлений
- Пересозданная после `_retire_table` таблица сразу получает индекс `merged_on`; миграция ключа на 1-й странице полного `full_load` завершается за один прогон.

---

### [F-12] Ошибка часовых поясов, удаление чужих таблиц из-за шаблона `LIKE 'tmpkeys_%'` и гонка `tuple concurrently updated` в `drop_orphaned_keys_tables()`

- **Критичность**: **Medium** (риск удаления чужих пользовательских таблиц в общей схеме, преждевременного удаления живой таблицы `tmpkeys_*` и падения параллельных воркеров; наш аудит + подтверждённый пункт `#02` внешнего отчёта)
- **Затронутые модули**: [full_load_keys.py](file:///J:/onecdc/src/onecdc/full_load_keys.py#L71-L115), [full_load_keys.py](file:///J:/onecdc/src/onecdc/full_load_keys.py#L147-L155), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1895-L1901).

#### Находка
1. **Неэкранированный символ `_` в SQL `LIKE` и нестрогий разбор имени таблицы**: при `db_temp_schema=None` (значение по умолчанию!) `drop_orphaned_keys_tables()` ищет таблицы в основной рабочей схеме запросом `AND c.relname LIKE 'tmpkeys_%'`. В SQL символ `_` — это **любой одиночный символ**, а не литеральное подчёркивание! Далее в Python строка `stamp = name[len(KEYS_TABLE_PREFIX):].split('_', 1)[0]` вообще не проверяет ни `name.startswith('tmpkeys_')`, ни наличие завершающего суффикса `_[0-9a-f]{8}`. В результате любая сторонняя/пользовательская таблица в той же схеме с именем вида `tmpkeysx200101010101_archive` или `tmpkeys_200101010101` **безвозвратно удаляется оператором `DROP TABLE IF EXISTS`**!
2. **Искажение возраста при разных `TimeZone` сессий PostgreSQL**: `_make_name()` форматирует `DB_NOW_WITH_TIMEZONE` (`now.strftime('%y%m%d%H%M%S')`) в часовом поясе сессии создателя без смещения, а `drop_orphaned_keys_tables()` приписывает прочитанному штампу пояс *своей* сессии (`created.replace(tzinfo=now.tzinfo)`), ошибаясь на разницу поясов (до ±18 ч) и удаляя активную таблицу `tmpkeys_*`.
3. **Гонка `tuple concurrently updated`**: вызов `drop_orphaned_keys_tables()` на старте каждого параллельного воркера `full_load_workers` приводит к одновременному `DROP TABLE IF EXISTS` одних и тех же таблиц и падению с `InternalError: tuple concurrently updated`.

#### Доказательства
- [full_load_keys.py](file:///J:/onecdc/src/onecdc/full_load_keys.py#L90-L108) — `c.relname LIKE :prefix` без `ESCAPE`, срез `name[len(KEYS_TABLE_PREFIX):]` без валидации формата и параллельный `DROP TABLE IF EXISTS`.
- [full_load_keys.py](file:///J:/onecdc/src/onecdc/full_load_keys.py#L149-L152) — `now.strftime(...)` без `.astimezone(timezone.utc)`.

#### Как нашли / Верификация
Анализ SQL-шаблона `LIKE`, формата имени `FullLoadKeys._make_name`, семантики `TimeZone` в `psycopg2` и параллельного DDL в PostgreSQL (объединено с подтверждённым пунктом `#02` внешнего отчёта).

#### Описание теста
1. Создать в основной схеме таблицы `tmpkeysx200101010101_sales` и `tmpkeys_200101010101_nohex`, вызвать `drop_orphaned_keys_tables(engine, schema)` — обе чужие таблицы обязаны остаться нетронутыми (сейчас обе удаляются!).
2. Создать `FullLoadKeys` в сессии `UTC-8`, через 10 часов проверить `drop_orphaned_keys_tables(..., older_than_hours=24)` в сессии `UTC+10` — таблица не удаляется.
3. Параллельный вызов из 4 потоков на 5 старых `tmpkeys_*` не вызывает `InternalError`.

#### Предложение по улучшению
1. В SQL использовать `c.relname LIKE 'tmpkeys\_%' ESCAPE '\'`, а в Python проверять имя строгим регулярным выражением `^tmpkeys_(\d{12})_.+_[0-9a-f]{8}$`.
2. Приводить `now` к `timezone.utc` и при создании имени (`now.astimezone(timezone.utc)`), и при проверке возраста (`created.replace(tzinfo=timezone.utc)`). (Для бесшовного перехода со старых таблиц одной и той же зоны это также безопасно при пороге 24 ч, либо добавить букву `Z` перед `_`: `tmpkeys_261229080000z_...` с поддержкой старого 12-цифрового формата).
3. Троттлить запуск `drop_orphaned_keys_tables` в `Replicator` под `threading.Lock()` (не чаще раза в час) и защищать удаление `pg_try_advisory_xact_lock(hashtext(qualified))`.

#### Критерии приемки исправлений
- Ни одна таблица, не соответствующая точному шаблону `^tmpkeys_\d{12}_.*_[0-9a-f]{8}$`, никогда не удаляется; расчёт возраста инвариантен к `TimeZone` и потокобезопасен.

---

### [F-13] Маскировка ошибок PostgreSQL под сбой `$metadata` в CDC, частичная запись документа при ошибке одной из его ТЧ и создание урезанных таблиц из `deleted-entry`

- **Критичность**: **Medium** (риск `CHANGES LOST` из-за сбоя нашей БД и нарушение полноты схемы/документа)
- **Затронутые модули**: [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L535-L544), [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L746-L772), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L956-L962), [change_reader.py](file:///J:/onecdc/src/onecdc/change_reader.py#L146-L175).

#### Находка
1. В `read_data_entries()` и `_run_once_claimed()` широкий `except Exception:` вокруг `self.metadata.get_metadata()` глотает `SQLAlchemyError` при записи в `onecdc_metadata_objects`/`onecdc_name_claims` как «ошибку чтения 1С», из-за чего новый объект может исчерпать `PARSE_FAILURE_LIMIT` и потеряться при проблеме в PostgreSQL.
2. В `_get_entity_records()` в режиме CDC сбой разбора одной ТЧ документа прерывает цикл `for table_part_key, table_part in table_parts.items():` через `raise`, сохраняя шапку и предыдущие ТЧ, но теряя здоровые последующие ТЧ того же документа.
3. Пакет с `at:deleted-entry` для ещё не созданной таблицы создаёт таблицу всего из 3 служебных колонок без бизнес-полей из `$metadata`, роняя DDL индексов витрин (`UndefinedColumn`).

#### Доказательства
- [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L535-L543), [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L760-L771), [change_reader.py](file:///J:/onecdc/src/onecdc/change_reader.py#L164-L166).

#### Как нашли / Верификация
Анализ границ исключений HTTP vs SQLAlchemy и атомарности разбора документа с несколькими ТЧ.

#### Описание теста
1. `OperationalError` внутри `_sync_objects` обязан пробрасываться из `run_once()`, не увеличивая `_parse_failures`.
2. Документ с `ТЧ1` (ок), `ТЧ2` (битая), `ТЧ3` (ок) в CDC разбирает `ТЧ1` и `ТЧ3`, фиксируя в `failed_objects` именно `ТЧ2`.
3. `deleted-entry` на пустой БД создаёт таблицу со всеми полями объекта из `$metadata`.

#### Предложение по улучшению
Не перехватывать `SQLAlchemyError` при фоновом/внеплановом `get_metadata()`; обрабатывать сбой отдельной ТЧ в CDC без прерывания разбора остальных ТЧ документа; при отсутствии таблицы в БД дополнять первую запись `deleted-entry` всеми полями `metadata_obj` со значением `None`.

#### Критерии приемки исправлений
- Сбои БД никогда не ведут к `CHANGES LOST`; здоровые ТЧ документа не отбрасываются; таблицы из `deleted-entry` имеют полную схему колонок.

---

### [F-14] Утечка пулов соединений БД в `onecdc.__main__` (`mode=once`) и потеря `connect_args` (включая `search_path`, SSL) / `creator` в `lease_engine()`

- **Критичность**: **Medium** (утечка потоков/пулов и работа пула аренды в чужой схеме `public` или отказ SSL; наш аудит + подтверждённый пункт `#16` внешнего отчёта)
- **Затронутые модули**: [__main__.py](file:///J:/onecdc/src/onecdc/__main__.py#L134-L144), [lease.py](file:///J:/onecdc/src/onecdc/lease.py#L69-L99).

#### Находка
1. В `onecdc.__main__.main()` при `ONECDC_MODE=once` не вызывается `replicator.close()`, оставляя незакрытыми пул `MergeTracker.heartbeat_engine` и поток `_node_lease`.
2. `lease_engine(engine)` вызывает `create_engine(engine.url, ...)` без сохранения `creator` / `connect_args` исходного пула `engine.pool._creator`:
   - если вызывающий код настроил схему через `connect_args={'options': '-c search_path=my_schema'}` при `db_schema=None`, основной `engine` создаёт таблицы в `my_schema`, а `lease_engine` подключается к `public` и падает с `UndefinedTable: relation "onecdc_exchange_nodes" does not exist` (или держит аренду в другой схеме!);
   - аналогично теряются SSL/TLS-параметры из `connect_args` (`sslmode='verify-full'`, `sslrootcert=...`), из-за чего служебный пул аренд и отметок живости **молча понижает уровень TLS-проверки подлинности сервера PostgreSQL до дефолтного `prefer` без корневого сертификата** (нарушение контроля **`S01`** аудита безопасности: *«Применить одинаковую политику TLS к соединениям репликации и служебным пулам»*), а также теряются Unix-сокеты и IAM-токены из `creator` (причём ленивый `create_engine` не бросает исключение в `try/except`, и обещанный откат на основной `engine` не срабатывает);
   - ключ кэша `str(engine.url)` скрывает пароль как `***` и никогда не освобождает движки из глобального `_LEASE_ENGINES`.

#### Доказательства
- [__main__.py](file:///J:/onecdc/src/onecdc/__main__.py#L134-L144) и [lease.py](file:///J:/onecdc/src/onecdc/lease.py#L84-L98).

#### Как нашли / Верификация
Сравнение создания `heartbeat_engine` в `dbmerge/tracking.py` и `lease_engine` в `onecdc/lease.py` (дополнено доказательством расхождения `search_path` из `#16` внешнего отчёта).

#### Описание теста
1. Создать `engine = create_engine(url, connect_args={'options': f'-c search_path={custom_schema}'})` и `Replicator(engine=engine, db_schema=None, ...)` — `run_once()` и `FullLoadClaim` обязаны работать в `custom_schema`.
2. В `ONECDC_MODE=once` проверить вызов `replicator.close()` и закрытие всех внутренних пулов.

#### Предложение по улучшению
1. Оборачивать `replicator` в `with replicator:` в `onecdc.__main__.main()` для обоих режимов (`once` и `loop`).
2. Создавать пул аренды с `creator=engine.pool._creator` (наследуя все `connect_args`, `options`, SSL и кастомный `creator` исходного `Engine`) на уровне экземпляра `Replicator` и вызывать `_lease_engine.dispose()` в `Replicator.close()`.

#### Критерии приемки исправлений
- `_lease_engine` полностью наследует параметры соединения (`search_path`, SSL, `creator`) основного `engine` и корректно закрывается вместе с `MergeTracker` при `close()`.

---

### [F-15] Дефекты 1С BSL-модулей (`onecdc-form-module.bsl`, `onecdc-throttle-module.bsl`): неподдерживаемые классы, коллизия кода узла, срыв round-robin и гонка параллельных запусков дросселя

- **Критичность**: **Medium** (провоцирование `CHANGES LOST`, ошибка записи нового узла обмена, голодание очереди и дублирование объекта в двух очередях отдачи; наш аудит + подтверждённые BSL-замечания внешнего отчёта)
- **Затронутые файлы**: [onecdc-form-module.bsl](file:///J:/onecdc/onecdc-form-module.bsl#L262-L288), [onecdc-form-module.bsl](file:///J:/onecdc/onecdc-form-module.bsl#L480-L490), [onecdc-form-module.bsl](file:///J:/onecdc/onecdc-form-module.bsl#L890-L971), [onecdc-throttle-module.bsl](file:///J:/onecdc/onecdc-throttle-module.bsl#L128-L130), [onecdc-throttle-module.bsl](file:///J:/onecdc/onecdc-throttle-module.bsl#L290-L375), [onecdc-throttle-module.bsl](file:///J:/onecdc/onecdc-throttle-module.bsl#L406-L416).

#### Находка
1. **Регистрация неподдерживаемых классов в `onecdc-form-module.bsl`**: форма предупреждает только о независимых РС, а «Инициализировать пробную выгрузку» регистрирует константы, планы счетов, ПВХ, регистры расчёта, бизнес-процессы и задачи, гарантированно приводя к `ERROR: CHANGES LOST` в Python.
2. **Коллизия усечённого кода узла в `УникальныйКодУзла()` ([onecdc-form-module.bsl](file:///J:/onecdc/onecdc-form-module.bsl#L269-L287))**: когда длина строкового счётчика `СтрДлина(Хвост) > ДлинаКода` (например, `ДлинаКода = 1`, коды `"A"` и `"1".."9"` заняты, `Счётчик = 10`), `Кандидат` становится `"10"` (длиннее `ДлинаКода`). `ПланыОбмена[ИмяПлана].НайтиПоКоду("10")` не находит двухсимвольный код и завершает цикл, после чего `НовыйУзел.Записать()` усекает `"10"` до `ДлинаКода = 1` (`"1"`), сталкиваясь с уже существующим узлом `"1"`!
3. **Падение `ХранилищеОбщихНастроек.Сохранить` в `onecdc-throttle-module.bsl`**: вызов стоит вне `Попытка ... Исключение` и без привилегированного режима — у регламентного задания под техпользователем без права `СохранениеДанныхПользователя` задание падает на каждом запуске, сбрасывая round-robin в позицию `0`.
4. **Отсутствие прикладной блокировки (`БлокировкаДанных`) при перекрытии запусков дросселя ([onecdc-throttle-module.bsl](file:///J:/onecdc/onecdc-throttle-module.bsl#L290-L375))**: выборка из `<Объект>.Изменения` с проверкой `НЕ В (&ДругиеУзлы)` выполняется **до** `НачатьТранзакцию()`. Если оператор запустил перенос вручную одновременно с регламентным заданием (или пересеклись задания `ЗапуститьПеренос1` и `ЗапуститьПеренос2` одного накопителя), оба сеанса до транзакции читают одну и ту же ссылку и помещают её сразу в **две очереди отдачи** (нарушая гарантию сохранения порядка версий одного объекта) либо превышают `ЛимитОчереди`.
5. **Отсутствие аудита необратимых административных операций в журнале регистрации 1С (`S03` из `security_2.5.0_53a1330.md`)**: в отличие от `onecdc-throttle-module.bsl` (где есть процедура `Лог()` с вызовом `ЗаписьЖурналаРегистрации`), серверные процедуры `onecdc-form-module.bsl` — `ОчиститьИзмененияОбъектаНаСервере` ([onecdc-form-module.bsl](file:///J:/onecdc/onecdc-form-module.bsl#L601-L607)), `ПолнаяВыгрузкаВсехОбъектовНаСервере` ([onecdc-form-module.bsl](file:///J:/onecdc/onecdc-form-module.bsl#L648-L650)), `ПолнаяОчисткаВсехИзмененийНаСервере` ([onecdc-form-module.bsl](file:///J:/onecdc/onecdc-form-module.bsl#L710-L712)) и глобальное переопределение публикации всей базы `ВключитьПланИЕгоОбъктыВODATAНаСервере` (`УстановитьСоставСтандартногоИнтерфейсаOData`, [onecdc-form-module.bsl](file:///J:/onecdc/onecdc-form-module.bsl#L769-L808)) — не оставляют записей в журнале регистрации 1С об инициаторе, плане, узле и числе сброшенных регистраций.

#### Доказательства
- [onecdc-form-module.bsl](file:///J:/onecdc/onecdc-form-module.bsl#L279-L283) — `Кандидат` не ограничен `ДлинаКода` при переполнении разрядности `Счётчик`.
- [onecdc-form-module.bsl](file:///J:/onecdc/onecdc-form-module.bsl#L949-L971) — расширенный список классов в `ЭтоРегистрСРегистратором` / `ЭтоСсылочныйОбъект`.
- [onecdc-throttle-module.bsl](file:///J:/onecdc/onecdc-throttle-module.bsl#L337-L345) и [onecdc-throttle-module.bsl](file:///J:/onecdc/onecdc-throttle-module.bsl#L414-L416).

#### Как нашли / Верификация
Анализ кода обоих `.bsl`-модулей и семантики транзакций/прав платформы 1С (объединено с BSL-наблюдениями внешнего отчёта).

#### Описание теста
1. В плане обмена с `ДлинаКода = 1` и занятыми кодами `"T"`, `"1".."9"` вызвать создание узла — функция обязана либо подобрать свободный символ в пределах `ДлинаКода`, либо выдать явное исключение исчерпания кодов до `Записать()`.
2. Параллельный запуск `ЗапуститьПеренос1` и `ЗапуститьПеренос2` для одного накопителя не должен помещать один и тот же документ одновременно в два узла отдачи.
3. Запуск дросселя без права `СохранениеДанныхПользователя` не роняет регламентное задание и двигает позицию round-robin.

#### Предложение по улучшению
1. Синхронизировать поддерживаемые типы объектов в обоих `.bsl`-модулях со списком `SUPPORTED_TYPES` Python-ядра.
2. В `УникальныйКодУзла` проверять `Если СтрДлина(Хвост) > ДлинаКода Тогда ВызватьИсключение ...` (либо перебирать алфавитно-цифровые коды длины `ДлинаКода`).
3. В `onecdc-throttle-module.bsl` выполнять работу с `ХранилищеОбщихНастроек` под `УстановитьПривилегированныйРежим(Истина)` внутри `Попытка ... Исключение`, а выборку и перенос порции защищать управляемой транзакционной блокировкой `Новый БлокировкаДанных` по пространству дросселя/накопителя (внутри `НачатьТранзакцию()`).

#### Критерии приемки исправлений
- Исключены регистрация неподдерживаемых объектов из UI `onecdc.epf`, усечение кода узла при переполнении счётчика, падение сохранения позиции обхода и гонка параллельных переносов одного накопителя.

---

### [F-23] `request_full_load()` ставит в очередь БД табличные части, которые `Replicator.full_load()` отвергает, вызывая бесконечный цикл ретраев в `run_forever`

- **Критичность**: **Medium** (вечный цикл безуспешных попыток фоновой выгрузки с засорением логов после вызова публичного API/CLI; подтверждённая находка `#15` внешнего отчёта)
- **Затронутые модули**: [metadata_reader.py](file:///J:/onecdc/src/onecdc/metadata_reader.py#L60-L91), [metadata_reader.py](file:///J:/onecdc/src/onecdc/metadata_reader.py#L455-L475), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1215-L1225), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L2200-L2240).

#### Находка
Табличные части (`Document_Заказ_Товары`) регистрируются как отдельные строки в `onecdc_metadata_objects` (с `received_via_cdc = False`), но прямая выгрузка табличной части запрещена архитектурой (`Replicator._refuse_table_part()` бросает `ValueError`, требуя выгружать объект-владелец `Document_Заказ`).

Однако публичная функция `onecdc.request_full_load(engine, names=["Document_Заказ_Товары"])` (и CLI `runner --full-load Document_Заказ_Товары`) **не проверяет, является ли запрошенный объект табличной частью**, и успешно ставит `full_load_is_required = True` в `onecdc_metadata_objects`! После этого фоновый диспетчер `Replicator.run_forever()` видит заявку в `list_full_load_required()`, запускает `_run_full_load('Document_Заказ_Товары')`, падает на `_refuse_table_part()` *до* `start_full_load` / `mark_full_loaded` (поэтому `full_load_is_required` никогда не сбрасывается!) и **бесконечно повторяет заведомо невыполнимое задание с backoff до ручного вмешательства в SQL**. При смешанном вызове `request_full_load(engine, ["Document_Заказ", "Document_Заказ_Товары"])` нарушается и атомарность отказа.

#### Доказательства
- [metadata_reader.py](file:///J:/onecdc/src/onecdc/metadata_reader.py#L75-L89) — `request_full_load` проверяет только наличие строки в `onecdc_metadata_objects` и `absent_from_metadata IS NOT TRUE`.
- [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1217-L1224) — `_refuse_table_part` бросает `ValueError` до захвата и снятия флага.

#### Как нашли / Верификация
Верификация находки `#15` внешнего отчёта сопоставлением `request_full_load`, `list_full_load_required` и `_run_full_load`. Полностью подтверждено.

#### Описание теста
Синхронизировать метаданные с `Document_Заказ` и его ТЧ `Document_Заказ_Товары`. Вызвать `request_full_load(engine, ["Document_Заказ", "Document_Заказ_Товары"], schema=schema)`: вызов обязан атомарно завершиться `FullLoadRequestError` с подсказкой заказать владельца `Document_Заказ`, не выставив `full_load_is_required = True` ни одной строке. Если же в БД уже оказалась строка ТЧ с `full_load_is_required = True`, `run_forever` должен сбросить некорректный флаг с понятным `ERROR`, а не уходить в бесконечный ретрай.

#### Предложение по улучшению
1. Добавить колонку `is_table_part BOOLEAN` в `onecdc_metadata_objects` (автоматически мигрируемую в `_ensure_table` и заполняемую в `_sync_objects`).
2. В `request_full_load()` при `requested is not None` проверять `is_table_part`: если среди запрошенных имён есть табличные части — атомарно отказывать с `FullLoadRequestError`, указывая их объекты-владельцы (а при `requested is None` также фильтровать `is_table_part.is_not(True)`).
3. В `_run_full_load()` при отказе `_refuse_table_part()` снимать ошибочно проставленный в БД `full_load_is_required = False`, чтобы исключить вечный цикл.

#### Критерии приемки исправлений
- `request_full_load()` атомарно отвергает табличные части с указанием владельца; `run_forever` никогда не зацикливается на табличных частях.

---

### [F-24] Внутрипроцессная гонка `Replicator.run_once()` на общем экземпляре и аварийное падение `StopSignal.wait()` с отрицательным `time.sleep`

- **Критичность**: **Medium** (параллельный `SelectChanges` одного узла двумя потоками одного объекта `Replicator` и аварийное падение фонового цикла вне `try/except`; подтверждённые находки `#07`, `#27` внешнего отчёта)
- **Затронутые модули**: [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L905-L936), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L2283-L2285), [lease.py](file:///J:/onecdc/src/onecdc/lease.py#L160-L176), [stop_signal.py](file:///J:/onecdc/src/onecdc/stop_signal.py#L134-L141), [cron_runner.py](file:///J:/onecdc/src/onecdc/cron_runner.py#L110).

#### Находка
1. **Отсутствие внутрипроцессной взаимной блокировки в `Replicator.run_once()`**: `Lease.acquire()` в БД разрешает повторный захват тому же `self.owner` (`WHERE owner IS NULL OR owner = :owner OR heartbeat < cutoff`), чтобы `run_forever()` мог удерживать аренду между итерациями. Но все потоки внутри одного экземпляра `Replicator` разделяют **один и тот же `self._node_lease.owner` и один мутабельный `self.changes` (`ChangeReader`)**! Если приложение случайно вызвало `rep.run_once()` (например, из HTTP-эндпоинта или триггера) параллельно с работающим `rep.run_forever()` (или из двух потоков), **оба потока одновременно получают `acquire() == True`**, параллельно запускают `SelectChanges` и мутируют `self.changes.data`, `exchange_message_no` и `self._parse_failures`.
2. **Гонка `ValueError: sleep length must be non-negative` в `StopSignal.wait()`**: в [stop_signal.py](file:///J:/onecdc/src/onecdc/stop_signal.py#L139-L141) часы `time.monotonic()` читаются **дважды**:
   ```python
   while not self.requested and time.monotonic() < deadline:
       time.sleep(min(1.0, deadline - time.monotonic()))
   ```
   Если поток был вытеснен ОС на доли миллисекунды ровно между проверкой `time.monotonic() < deadline` и вычислением `deadline - time.monotonic()` (либо `wait()` вызван с `seconds < 0`, что возможно в `FullLoadCron` при `(next_run - datetime.now()).total_seconds() < 0`!), аргумент `time.sleep` становится отрицательным и Python выбрасывает `ValueError: sleep length must be non-negative`. И в `Replicator._replication_loop` ([replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L2284)), и в `FullLoadCron.run_forever` ([cron_runner.py](file:///J:/onecdc/src/onecdc/cron_runner.py#L110)) вызов `stop.wait(...)` находится **снаружи блока `try/except`** и убивает весь демонический поток!

#### Доказательства
- [lease.py](file:///J:/onecdc/src/onecdc/lease.py#L168-L171) и [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L911-L925) — отсутствие `threading.Lock` вокруг цикла CDC одного экземпляра.
- [stop_signal.py](file:///J:/onecdc/src/onecdc/stop_signal.py#L138-L141) — двойное чтение `time.monotonic()` без `max(0.0, ...)`.

#### Как нашли / Верификация
Верификация находок `#07` и `#27` внешнего отчёта по коду `Lease`, `Replicator`, `FullLoadCron` и `StopSignal`. Полностью подтверждено.

#### Описание теста
1. Запустить два потока на одном `rep`: первый удерживает `run_once()` внутри чтения 1С, второй параллельно вызывает `rep.run_once()` — второй вызов обязан немедленно пропустить цикл (или сериализоваться через non-blocking `self._cdc_lock.acquire(blocking=False)`), не заходя в `_run_once_claimed` и не сбрасывая аренду первого потока в `finally`!
2. Вызвать `StopSignal().wait(-0.05)` и смоделировать скачок `time.monotonic` между двумя вызовами на границе `deadline` — `wait()` должен завершиться штатно без `ValueError`.

#### Предложение по улучшению
1. Добавить в `Replicator` нереентерабельный `self._cdc_lock = threading.Lock()`: в `run_once()` захватывать `if not self._cdc_lock.acquire(blocking=False): logger.info(...); return` и освобождать в `finally:` (так второй поток того же экземпляра ни войдёт в `self.changes`, ни сбросит `_node_lease.release` у активного `run_forever`!).
2. В `StopSignal.wait(seconds)` вычислять остаток времени один раз за итерацию:
   ```python
   if seconds <= 0:
       return
   deadline = time.monotonic() + seconds
   while not self.requested:
       remaining = deadline - time.monotonic()
       if remaining <= 0:
           break
       time.sleep(min(1.0, remaining))
   ```

#### Критерии приемки исправлений
- Два потока на одном `Replicator` никогда не могут параллельно войти в `_run_once_claimed` или сорвать аренду друг другу; `StopSignal.wait` безопасен при любых отрицательных и пограничных интервалах.

---

### [F-16] Точечные дефекты краевых условий (ложный `mark_missing_performed=true`, поле `Active` вне регистров, префиксный поиск в `_full_load_tables`, `<message>` без `m:`, таймауты `docker-supervisor.py`)

- **Критичность**: **Low–Medium** (наш аудит + подтверждённый пункт `#26` внешнего отчёта)
- **Затронутые модули**: [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1480-L1487), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1943-L1949), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L2181-L2185), [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L884-L885), [common_functions.py](file:///J:/onecdc/src/onecdc/common_functions.py#L268-L270), [docker-supervisor.py](file:///J:/onecdc/docker-supervisor.py#L25-L34), [docker-supervisor.py](file:///J:/onecdc/docker-supervisor.py#L122-L130).

#### Находка и доказательства
1. **Ложная запись `mark_missing_performed = true` в `onecdc_replicator_log` при отказе `_mark_missing_rows` ([replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1480-L1486) vs [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1943-L1949))**: когда при периодической выгрузке в целевой таблице отсутствует колонка `date_column`, `_mark_missing_rows()` пишет `ERROR: cannot mark missing rows...` и выходит по `return 0`, но вызывающий `_load_object()` безусловно ставит `run.marking_performed = True`, записывая ложный `mark_missing_performed = true` в журнал БД.
2. **Ложная пометка удаления по пользовательскому полю `Active` ([data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L884-L885))**: `fields.get(ACTIVE_FIELD) is False` помечает `is_deleted_or_empty = True` для любого класса объекта, включая справочники и документы англоязычных конфигураций с пользовательским реквизитом `Active = false`.
3. **Префиксный захват чужих объектов в `_full_load_tables` ([replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L2181-L2185))**: отбор по `name.startswith(object_name + '_')` захватывает самостоятельный документ `Document_Заказ_Корректировка` при выгрузке `Document_Заказ`.
4. **Нераспознавание `<message>` без префикса `m:` в `extract_error_text()` ([common_functions.py](file:///J:/onecdc/src/onecdc/common_functions.py#L268))**: стандартный 404 OData 1С (`ODATA_NOT_FOUND` из `test_response_trust.py`) использует `<message>` в пространстве имён по умолчанию и не извлекается регулярным выражением `<m:message...>`.
5. **Отсутствие таймаутов в `docker-supervisor.py` ([docker-supervisor.py](file:///J:/onecdc/docker-supervisor.py#L25-L30), [docker-supervisor.py](file:///J:/onecdc/docker-supervisor.py#L126-L130))**: отсутствие эскалации `terminate() -> kill()` и таймаута клиентского сокета блокирует `runner --restart` до 15 минут при зависшем чтении сокета к 1С.

#### Как нашли / Верификация
Построчная проверка граничных условий вспомогательных функций (пункт 1 дополнен подтверждённым `#26` внешнего отчёта).

#### Описание теста
1. Вызвать периодический `full_load(..., date_field=..., date_from=..., mark_missing=True)` на существующей таблице без колонки `date_column` (или с пустым ответом 1С): в `onecdc_replicator_log` поле `mark_missing_performed` обязано остаться `False`.
2. Проверить `Active=false` на `Catalog_Users` (`is_deleted_or_empty == False`), `_full_load_tables('Document_Заказ')` при наличии `Document_Заказ_Корректировка`, `extract_error_text(ODATA_NOT_FOUND)` и эскалацию `kill()` в `docker-supervisor.py`.

#### Предложение по улучшению
1. Возвращать из `_mark_missing_rows()` пару `(marked: int, performed: bool)` и выставлять `run.marking_performed = performed`.
2. Проверять `DELETION_MARK_FIELD` только у `ENTITY_TYPES`, а `ACTIVE_FIELD` — только у подчинённых регистров; в `_full_load_tables` использовать `[object_name, *self._table_parts_of(object_name)]`; в `extract_error_text` поддержать `(?:m:)?message` + `html.unescape()`; в `docker-supervisor.py` добавить grace-таймаут остановки с переходом к `kill()` и таймаут сокета клиента.

#### Критерии приемки исправлений
- `mark_missing_performed` становится `True` только тогда, когда сверка реально выполнена; все остальные 4 краевых теста проходят без регрессий.

---

### [F-25] Нераспознавание Atom-элементов с префиксом пространства имён (`<a:entry>`) превращает непустой ответ в пустой и провоцирует массовый `mark_missing`

- **Критичность**: **Low–Medium** (защитное ужесточение XML-парсера против тихой потери выдачи при префиксной сериализации Atom; подтверждённая находка `#08` внешнего отчёта с технической оговоркой)
- **Затронутые модули**: [common_functions.py](file:///J:/onecdc/src/onecdc/common_functions.py#L387-L400), [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L430-L438), [change_reader.py](file:///J:/onecdc/src/onecdc/change_reader.py#L120-L128).

#### Находка
`parse_odata()` вызывает `xmltodict.parse` в режиме `process_namespaces=False` (по умолчанию) и ищет буквальные имена тегов `'feed'` и `'entry'` (`feed.get('entry') or []`). Штатная платформа 1С 8.3–8.5 действительно сериализует Atom в пространстве имён по умолчанию без префикса (`<feed xmlns="http://www.w3.org/2005/Atom"><entry>...`). Однако с точки зрения стандарта XML/Atom документ `<a:feed xmlns:a="http://www.w3.org/2005/Atom"><a:entry>...</a:entry></a:feed>` или `<feed ...><atom:entry>...</atom:entry></feed>` (например, после переформатирования XML корпоративным API-шлюзом/прокси или в новой версии платформы):
- в первом случае отклоняется `ODataFormatError` (безопасно),
- а во втором случае (`<feed>` без префикса, но дочерние `<a:entry>` с префиксом, либо неизвестная структура элементов внутри `<feed>`) `feed.get('entry')` молча возвращает `None` → **`[]` (0 записей)**! При `full_load(..., mark_missing=True)` пустая первая страница интерпретируется как «в 1С записей больше нет» и **помечает удалённой всю таблицу в PostgreSQL**.

#### Доказательства
- [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L433-L436) и [change_reader.py](file:///J:/onecdc/src/onecdc/change_reader.py#L121-L125):
  ```python
  feed = parse_odata(body, 'feed', ..., force_list=('entry',))
  data_entries = feed.get('entry') or []
  ```

#### Как нашли / Верификация
Верификация находки `#08` внешнего отчёта: на нативных ответах 1С 8.3–8.5 дефект не воспроизводится (1С не ставит префикс на Atom), но в случае модификации XML промежуточным шлюзом отсутствие проверки неизвестных/префиксных элементов `<*:entry>` действительно ведёт к молчаливому `0 entries` + `mark_missing`.

#### Описание теста
Передать в `DataReader.read_object()` и `ChangeReader.read_changes()` XML `<feed xmlns="http://www.w3.org/2005/Atom" xmlns:a="http://www.w3.org/2005/Atom"><a:entry>...</a:entry></feed>`: парсер не должен возвращать пустой список записей (обязан либо нормализовать стандартные URI пространств имён Atom/OData/EDMX, либо выбросить `ODataFormatError` при обнаружении любых префиксных ключей `*:entry` / `*:deleted-entry` в `feed`).

#### Предложение по улучшению
В `parse_odata()` проверять корневой элемент и при отсутствии ожидаемых ключей `'entry'` / `'at:deleted-entry'` отклонять через `ODataFormatError` любой `<feed>`, содержащий префиксные варианты тегов записей (`any(k.endswith(':entry') or k.endswith(':deleted-entry') for k in feed)`) либо не имеющий стандартного Atom `xmlns="http://www.w3.org/2005/Atom"`.

#### Критерии приемки исправлений
- Ни один непустой Atom-ответ с префиксными `<*:entry>` не может быть молча интерпретирован как пустая выборка `[]`.

---

### [F-26] Утечка пароля БД в `_check_engine()`, дамп бизнес-данных/ПДн в параметрах `SQLAlchemyError` и ответах 1С на уровне `INFO`/`ERROR`, а также неудаляемый файл восстановления `/tmp/*-restore.json`

- **Критичность**: **Medium–High** (прямое раскрытие пароля БД и чувствительных бизнес-данных в стандартном потоке логов контейнера/сборщика и в `/tmp`; подтверждённые контроли **`S05`, `S06`** аудита безопасности + найденная при проверке утечка в `_check_engine`)
- **Затронутые модули**: [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L308-L315), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L557-L566), [__main__.py](file:///J:/onecdc/src/onecdc/__main__.py#L92-L93), [lease.py](file:///J:/onecdc/src/onecdc/lease.py#L92-L93), [config/runner.py](file:///J:/onecdc/config/runner.py#L89-L94), [config/runner_marts.py](file:///J:/onecdc/config/runner_marts.py#L60-L65), [common_functions.py](file:///J:/onecdc/src/onecdc/common_functions.py#L385-L411), [tests/test_live_odata_traffic.py](file:///J:/onecdc/tests/test_live_odata_traffic.py#L36-L57), [tests/test_live_odata_traffic.py](file:///J:/onecdc/tests/test_live_odata_traffic.py#L169-L196).

#### Находка
Проект целенаправленно защищает логи от попадания паролей и значений полей на уровне `INFO`/`WARNING` ([test_secrets_in_logs.py](file:///J:/onecdc/tests/test_secrets_in_logs.py#L1-L6)), но проверка контроля **`S05`** и **`S06`** выявила **четыре открытых канала утечки**:
1. **Прямая печать пароля БД в `_check_engine(engine)` ([replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L312-L314))**: если разработчик ошибочно передал в `Replicator(engine=...)` строку подключения `postgresql+psycopg2://user:s3cret@host/db` вместо объекта `Engine` (ровно та ошибка, ради которой написана специальная ветка `if isinstance(engine, str):`), функция выбрасывает `ValueError(f"... pass create_engine({engine!r})")` **без `_hide_userinfo(engine)`**, отправляя пароль БД открытым текстом в stderr и централизованный сборщик логов!
2. **Дамп полных строк бизнес-данных (ПДн, ИНН, ФИО, сумм) в параметрах `SQLAlchemyError` при штатном `ONECDC_LOG_LEVEL=INFO`**:
   - Ни один вызов `create_engine(...)` в проекте (`__main__.py:92`, `lease.py:92`, `config/runner.py:89`, `config/runner_marts.py:60,64`, `config/handlers/*.py`) не включает `hide_parameters=True`.
   - При этом `_log_failure()` ([replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L557-L566)) сокращает вывод только для `OperationalError`, а любые другие исключения SQLAlchemy (`IntegrityError`, `DataError`, `ProgrammingError`, `InternalError`) отправляет в `logger.exception(...)`, который форматирует `[SQL: ...] [parameters: {...}]` со всеми значениями колонок упавшей пачки на уровне `ERROR`!
3. **Сырые фрагменты ответов сервера в `ERROR`-сообщениях**: `parse_odata()` ([common_functions.py](file:///J:/onecdc/src/onecdc/common_functions.py#L386-L393)) включает в текст `ODataFormatError` срез `body[:120]!r`, а `raise_for_status()` ([common_functions.py](file:///J:/onecdc/src/onecdc/common_functions.py#L408-L410)) логирует на уровне `ERROR` до `500` символов тела ответа сервера/шлюза (и `__main__.py:143` печатает сырой `RequestException`). При ошибках SSO/прокси или частично битом XML в эти фрагменты попадают сессионные маркеры и значения реквизитов 1С.
4. **Оставление копии живых бизнес-записей 1С в общедоступном `/tmp` ([tests/test_live_odata_traffic.py](file:///J:/onecdc/tests/test_live_odata_traffic.py#L36))**: при запуске теста на стенде файл `backup = Path(f'/tmp/{schema}-restore.json')` создаётся через `backup.write_text(...)` с правами по умолчанию (`0644` — доступен на чтение всем локальным пользователям машины) и **не удаляется даже после успешной проверки восстановления** на строке 185.

#### Доказательства
- [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L312-L314):
  ```python
  if isinstance(engine, str):
      raise ValueError("engine must be a SQLAlchemy Engine, not a connection string: "
                       f"pass create_engine({engine!r})")
  ```
- [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L562-L565) — только `elif isinstance(exc, OperationalError):`, остальные `SQLAlchemyError` уходят в `logger.exception`.
- [__main__.py](file:///J:/onecdc/src/onecdc/__main__.py#L92-L93) и [config/runner.py](file:///J:/onecdc/config/runner.py#L89-L94) — `create_engine(...)` без `hide_parameters=True`.
- [tests/test_live_odata_traffic.py](file:///J:/onecdc/tests/test_live_odata_traffic.py#L36) и [tests/test_live_odata_traffic.py](file:///J:/onecdc/tests/test_live_odata_traffic.py#L184-L186) — запись в `/tmp` без `0o600` и без `unlink()` после успешного восстановления.

#### Как нашли / Верификация
Покодовая проверка контролей **`S05`** и **`S06`** из [security_2.5.0_53a1330.md](file:///J:/onecdc/audit/security_2.5.0_53a1330.md) по всем точкам создания `Engine`, обработчикам исключений и тестам секретов.

#### Описание теста
1. Вызвать `_check_engine("postgresql+psycopg2://cdc:TopSecret123@db/dwh")` — в тексте `ValueError` не должно быть `TopSecret123`, должен присутствовать `***@`.
2. При уровне логгера `INFO` вызвать сбой `DataError` / `IntegrityError` при вставке строки с синтетическим маркером `'PII_SECRET_MARKER_7701'` через движок CLI/`runner.py` и обработать исключение через `_log_failure`: маркер `'PII_SECRET_MARKER_7701'` не должен присутствовать ни в `caplog`, ни в `onecdc_replicator_log.error_message`.
3. При уровне `INFO` подать в `parse_odata` невалидный ответ с маркером `'BODY_PII_MARKER'` — на уровне `INFO`/`ERROR` логируются контекст, длина и причина отказа без сырого тела (фрагмент тела выводится только на `DEBUG`).

#### Предложение по улучшению
1. В `_check_engine()` маскировать строку через `_hide_userinfo(engine)` перед включением в `ValueError`.
2. Передавать `hide_parameters=True` (настраиваемо, по умолчанию `True` при `LOG_LEVEL != DEBUG`) во все `create_engine(...)` в `__main__.py`, `lease.py`, `config/runner.py`, `config/runner_marts.py` и `config/handlers/*.py`; в `_log_failure()` также маскировать параметры/userinfo у любых `SQLAlchemyError` (например, логируя `exc.orig` первой строкой без списка `exc.params` на уровнях выше `DEBUG`, даже если внешний `Engine` передан пользователем без `hide_parameters=True`!).
3. В `parse_odata()` и `raise_for_status()` на уровне `INFO`/`ERROR` оставлять метаданные запроса, HTTP-код, размер и код/класс ошибки, переводя сырой срез тела `body[:120]` в `logger.debug(...)` (или за опциональный флаг подробной диагностики); применять `_hide_userinfo` к тексту `RequestException` и `reason` в `request_full_load`.
4. В `tests/test_live_odata_traffic.py` создавать файл восстановления в приватном каталоге с правами `0o600` (`os.open(..., 0o600)`) и удалять его (`backup.unlink(missing_ok=True)`) сразу после подтверждённого восстановления на строке 185 (оставляя на диске только при `failures`).

#### Критерии приемки исправлений
- Синтетические маркеры пароля БД, пароля OData, параметров SQL-строки и тела ответа не попадают в stdout/stderr и `onecdc_replicator_log` на уровне `INFO` при ошибках конфигурации, БД, HTTP и XML.
- Файл восстановления живого теста защищён правами `0600` и автоматически удаляется после успешного отката изменений.

---

### [F-27] Отсутствие поддержки файловых секретов (`*_FILE`), избыточное наследование секретов в `docker-supervisor.py`, окно TOCTOU на сокете в `/tmp` и недоступность лимитов ресурсов через `ONECDC_*`

- **Критичность**: **Medium** (усложнение безопасной доставки секретов без env-переменных, нарушение изоляции секретов между CDC и витринами, локальная гонка прав на сокет и невозможность подстроить лимит памяти ответа из env; подтверждённые контроли **`S02`, `S07`, `S10`** аудита безопасности)
- **Затронутые модули**: [__main__.py](file:///J:/onecdc/src/onecdc/__main__.py#L30-L115), [config/runner.py](file:///J:/onecdc/config/runner.py#L45-L130), [config/runner_marts.py](file:///J:/onecdc/config/runner_marts.py#L50-L70), [docker-supervisor.py](file:///J:/onecdc/docker-supervisor.py#L14-L72), [docker-compose.yml](file:///J:/onecdc/docker-compose.yml#L22-L75), [README_ENV.md](file:///J:/onecdc/README_ENV.md#L133-L136).

#### Находка
1. **Отсутствие чтения секретов из файлов (`*_FILE`) и литерал `user:pass` в `docker-compose.yml` (`S02`)**: ни `src/onecdc/__main__.py`, ни `config/runner.py`, ни `config/runner_marts.py` не поддерживают стандартный паттерн Docker Compose Secrets / Kubernetes (`ONECDC_ODATA_PASSWORD_FILE`, `ONECDC_DB_URL_FILE`, `ONECDC_CLICKHOUSE_URL_FILE`), вынуждая передавать все пароли через переменные окружения процесса. При этом в [docker-compose.yml](file:///J:/onecdc/docker-compose.yml#L23) для `ONECDC_DB_URL` оставлен буквальный шаблон `"postgresql+psycopg2://user:pass@dbhost:5432/dwh"` (вопреки собственному правилу со строки 28 для `ONECDC_ODATA_PASSWORD`, предупреждающему об утечке литералов в git).
2. **Общее окружение секретов у `runner.py` и `runner_marts.py` в `docker-supervisor.py` (`S02`)**: в [docker-supervisor.py](file:///J:/onecdc/docker-supervisor.py#L57-L58) `subprocess.Popen([sys.executable, str(SCRIPTS[name])])` передаёт дочерним процессам всё окружение контейнера целиком: процесс витрин `runner_marts.py` получает пароль к 1С (`ONECDC_ODATA_PASSWORD*`), который ему не нужен вовсе, а процесс репликации `runner.py` получает учётные данные ClickHouse (`ONECDC_CLICKHOUSE_URL*`).
3. **Сокет управления в общедоступном `/tmp` и окно TOCTOU между `bind` и `chmod` (`S07`)**: `docker-supervisor.py` ([docker-supervisor.py](file:///J:/onecdc/docker-supervisor.py#L16), [docker-supervisor.py](file:///J:/onecdc/docker-supervisor.py#L65-L69)) создаёт `/tmp/onecdc-control.sock` с `umask` по умолчанию в `server.bind(SOCKET)` и лишь следующей строкой выполняет `os.chmod(SOCKET, 0o600)`. При использовании общего `/tmp` (или совместном запуске нескольких экземпляров на хосте) путь фиксирован и открыт в коротком окне между `bind` и `chmod`.
4. **Недоступность защитных лимитов `max_response_bytes` и `request_timeout` через переменные окружения (`S10`)**: как подтверждает [README_ENV.md](file:///J:/onecdc/README_ENV.md#L133-L135), оператор стандартного Docker-контейнера без написания собственного Python-кода не может снизить `MAX_RESPONSE_BYTES` (512 МБ на поток) или таймаут `(60, 900)` под фактический `mem_limit` контейнера.

#### Доказательства
- [docker-supervisor.py](file:///J:/onecdc/docker-supervisor.py#L57-L69):
  ```python
  def start(name):
      workers[name] = subprocess.Popen([sys.executable, str(SCRIPTS[name])])
  ...
      Path(SOCKET).unlink(missing_ok=True)
      server.bind(SOCKET)
      os.chmod(SOCKET, 0o600)
  ```
- [docker-compose.yml](file:///J:/onecdc/docker-compose.yml#L23) — `ONECDC_DB_URL: "postgresql+psycopg2://user:pass@dbhost:5432/dwh"`.
- [__main__.py](file:///J:/onecdc/src/onecdc/__main__.py#L72-L115) — отсутствие `*_FILE` и `ONECDC_MAX_RESPONSE_BYTES` / `ONECDC_REQUEST_TIMEOUT`.

#### Как нашли / Верификация
Верификация областей контроля **`S02`**, **`S07`**, **`S10`** и практического плана из [security_2.5.0_53a1330.md](file:///J:/onecdc/audit/security_2.5.0_53a1330.md).

#### Описание теста
1. Передать секрет через временный файл `ONECDC_ODATA_PASSWORD_FILE` (с переводом строки `\n` на конце) и `ONECDC_DB_URL_FILE`: загрузчик секретов читает значение без завершающего `\r\n`, отвергает одновременное задание `VAR` и `VAR_FILE` (не печатая само значение секрета в тексте ошибки!) и выдаёт понятную ошибку при пустом/недоступном файле.
2. Проверить окружение дочерних процессов `docker-supervisor.py`: в `env` процесса `marts` отсутствуют `ONECDC_ODATA_*`, а в `env` процесса `runner` отсутствуют `ONECDC_CLICKHOUSE_*`.
3. Проверить, что управляющий сокет создаётся внутри приватного подкаталога с правами `0700` (или под `os.umask(0o077)` до `bind`), сразу имея права `0600` без окна TOCTOU.
4. Проверить настройку `ONECDC_MAX_RESPONSE_BYTES` и `ONECDC_REQUEST_TIMEOUT` из окружения в `__main__.py` и `config/runner.py`.

#### Предложение по улучшению
1. Реализовать компактный общий хелпер `read_secret_env(name)` в `onecdc` (поддерживающий `<NAME>` и `<NAME>_FILE` с взаимным исключением, обрезкой одного финального `\r?\n` и ошибками без эха секрета) и использовать его в `__main__.py`, `config/runner.py`, `config/runner_marts.py`; в `docker-compose.yml` заменить литерал `ONECDC_DB_URL` на `"${ONECDC_DB_URL}"` (и задокументировать запуск витрин отдельным сервисом Compose с собственным набором секретов).
2. В `docker-supervisor.py` фильтровать словарь `env` при запуске воркеров (`runner` не получает `ONECDC_CLICKHOUSE_*`, `marts` не получает `ONECDC_ODATA_*`) и создавать сокет в приватной директории `0700` (например, `ONECDC_CONTROL_SOCKET` или `/tmp/onecdc-<uid>/control.sock`) под `umask(0o077)` до `bind()`.
3. Поддержать необязательные переменные `ONECDC_MAX_RESPONSE_BYTES` и `ONECDC_REQUEST_TIMEOUT` в `__main__.py` и `config/runner.py`.

#### Критерии приемки исправлений
- Секреты принимаются как из переменных окружения, так и из `*_FILE` без утечек значения при ошибках; подпроцессы супервизора не видят чужих секретов; сокет создаётся атомарно без окна прав шире `0600`; лимиты ответа и таймауты управляются из окружения.

---

### [F-28] Создание индексов на исходных таблицах репликатора внутри `setup()` витрин блокирует разделение привилегий ролей PostgreSQL (`SELECT`-only на сырые данные)

- **Критичность**: **Medium** (нарушение принципа минимальных привилегий в БД: процесс витрин вынужден работать под ролью владельца сырых таблиц репликатора; подтверждённый контроль **`S04`** аудита безопасности)
- **Затронутые модули**: [zakazy_klientov.py](file:///J:/onecdc/config/handlers/zakazy_klientov.py#L76-L86), [zakazy_klientov_grouped.py](file:///J:/onecdc/config/handlers/zakazy_klientov_grouped.py#L139-L152).

#### Находка
В обоих PostgreSQL-шаблонах витрин (`ZakazyKlientov` и `ZakazyKlientovGrouped`) скрипт `POSTGRES_DDL`, выполняемый автоматически в `MartHandler.setup()` при старте процесса витрин, помимо создания самой целевой таблицы витрины выполняет `CREATE INDEX IF NOT EXISTS` **непосредственно на исходных таблицах репликатора** (`"AccumulationRegister_ZakazyKlientov"`, `"Document_ZakazKlienta"`).

В PostgreSQL команда `CREATE INDEX` (даже с `IF NOT EXISTS`, когда индекс ещё не создан, а в некоторых случаях и при проверке прав владения) требует быть **владельцем исходной таблицы (`table owner`)** или суперпользователем — обычного права `SELECT` на схему/таблицы репликатора недостаточно (`InsufficientPrivilege: must be owner of table`). Из-за этого невозможно разнести репликатор и обработчики витрин по разным ролям БД (где роль витрины имеет только `SELECT` на сырые таблицы 1С, `USAGE/CREATE` в схеме витрин и доступ к таблице `MergeTracker`).

#### Доказательства
- [zakazy_klientov.py](file:///J:/onecdc/config/handlers/zakazy_klientov.py#L79-L85):
  ```sql
  CREATE INDEX IF NOT EXISTS "ix_AccumulationRegister_ZakazyKlientov_Nomenklatura_Key" ON
      "{schema}"."AccumulationRegister_ZakazyKlientov" USING btree ("Nomenklatura_Key");
  CREATE INDEX IF NOT EXISTS "ix_AccumulationRegister_ZakazyKlientov_Period" ON
      "{schema}"."AccumulationRegister_ZakazyKlientov" USING btree ("Period");
  ```
- [zakazy_klientov_grouped.py](file:///J:/onecdc/config/handlers/zakazy_klientov_grouped.py#L139-L151) — аналогичный `CREATE INDEX IF NOT EXISTS` на `"AccumulationRegister_ZakazyKlientov"` и `"Document_ZakazKlienta"`.

#### Как нашли / Верификация
Верификация ограничения внедрения из раздела **`S04`** [security_2.5.0_53a1330.md](file:///J:/onecdc/audit/security_2.5.0_53a1330.md) по DDL всех шаблонов `config/handlers/` и модели привилегий PostgreSQL.

#### Описание теста
Создать схему репликатора под ролью `cdc_owner` (заполнив исходные таблицы), и отдельную роль `mart_runner` с `USAGE` на схему репликатора, `SELECT` на исходные таблицы, правами на таблицы `MergeTracker` и правами владельца на целевую схему/таблицу витрины. Запустить `ZakazyKlientov(...).run_once(rebuild=True)` под `mart_runner` — витрина обязана успешно стартовать и собраться без `InsufficientPrivilege` (и с поддержкой отдельной целевой схемы `mart_schema` при необходимости).

#### Предложение по улучшению
1. Разделить в шаблонах `ZakazyKlientov` и `ZakazyKlientovGrouped` DDL собственной таблицы витрины и рекомендательный DDL индексов на таблицах источника (`SOURCE_INDEXES_DDL`): сначала проверять через `pg_indexes` наличие нужного индекса на таблице источника; если индекс уже создан владельцем схемы — вообще не выполнять `CREATE INDEX`; если индекса нет — пробовать создать его в отдельном `SAVEPOINT` и при `InsufficientPrivilege` не ронять витрину, а выводить одно информативное `WARNING` с готовой SQL-командой `CREATE INDEX` для владельца схемы репликации!
2. Поддержать опциональный параметр `target_schema` (отдельный от `source_schema` репликатора) в шаблонах витрин и `runner_marts.py` (`ONECDC_MART_SCHEMA`), чтобы витрины могли писать результат в собственную схему БД.

#### Критерии приемки исправлений
- Обработчики витрин штатно работают как в единой схеме под одним пользователем (создавая индексы автоматически), так и под выделенной ролью `mart_runner`, имеющей только `SELECT` на схему репликатора и права записи в схему витрин / трекера.

---

### [F-29] Незафиксированные транзитивные зависимости при сборке `Dockerfile` (в обход `uv.lock`), плавающие теги образов и отсутствие ограничений `permissions` / SHA-пинов в `.github/workflows/ci.yml`

- **Критичность**: **Medium** (риск расхождения пакетов в продакшен-образе с протестированным `uv.lock` и supply-chain риски сборки/CI; подтверждённый контроль **`S08`** аудита безопасности)
- **Затронутые файлы**: [Dockerfile](file:///J:/onecdc/Dockerfile#L1-L32), [docker-compose.yml](file:///J:/onecdc/docker-compose.yml#L10-L12), [.github/workflows/ci.yml](file:///J:/onecdc/.github/workflows/ci.yml#L1-L37).

#### Находка
1. **Игнорирование `uv.lock` при сборке Docker-образа ([Dockerfile](file:///J:/onecdc/Dockerfile#L6-L29))**: хотя в репозитории поддерживается строгий `uv.lock` с SHA-256 хэшами всех пакетов и CI проверяет именно его (`uv sync --extra dev --locked`), `Dockerfile` ставит пакет командой `pip install --no-cache-dir "onecdc[postgres,clickhouse]==${ONECDC_VERSION}"` с разрешением транзитивных зависимостей на лету без фиксации версий и хэшей, а базовый образ задан плавающим тегом `FROM python:3.13-slim`. Две сборки образа для одной и той же версии `2.5.0` получают разный состав транзитивных библиотек (`sqlalchemy`, `dbmerge`, `requests`, `urllib3`, `clickhouse-connect`), не совпадающий с проверенным в CI.
2. **Плавающий тег `:latest` в `docker-compose.yml` ([docker-compose.yml](file:///J:/onecdc/docker-compose.yml#L11))**: `image: sobolevp/onecdc:latest` не фиксирует ни версию релиза, ни `@sha256:...` digest образа.
3. **Отсутствие `permissions: contents: read` и SHA-пинов в GitHub Actions ([.github/workflows/ci.yml](file:///J:/onecdc/.github/workflows/ci.yml#L1-L36))**: workflow не объявляет минимальные права токена `GITHUB_TOKEN` (`permissions: contents: read`) и подключает внешние действия по изменяемым тегам `actions/checkout@v4` и `astral-sh/setup-uv@v5` вместо полных 40-символьных SHA коммитов.

#### Доказательства
- [Dockerfile](file:///J:/onecdc/Dockerfile#L6-L7) и [Dockerfile](file:///J:/onecdc/Dockerfile#L27-L28).
- [docker-compose.yml](file:///J:/onecdc/docker-compose.yml#L11) — `image: sobolevp/onecdc:latest`.
- [.github/workflows/ci.yml](file:///J:/onecdc/.github/workflows/ci.yml#L1-L36) — отсутствие `permissions:` и использование `@v4` / `@v5`.

#### Как нашли / Верификация
Построчная верификация раздела **`S08`** из [security_2.5.0_53a1330.md](file:///J:/onecdc/audit/security_2.5.0_53a1330.md) по `Dockerfile`, `docker-compose.yml` и `.github/workflows/ci.yml`.

#### Описание теста
1. Проверить `.github/workflows/ci.yml` статическим валидатором (или тестом структуры YAML): задан верхнеуровневый `permissions: { contents: read }`, а все `uses:` зафиксированы полными 40-символьными SHA с комментарием версии.
2. Проверить воспроизводимость сборки `Dockerfile`: установка зависимостей выполняется по зафиксированному lock-файлу с проверкой хэшей (`uv sync --frozen --no-dev` или экспортированный `requirements.txt --require-hashes`), а метаданные сборки (`org.opencontainers.image.revision`) сохраняются в `LABEL`.

#### Предложение по улучшению
1. В `.github/workflows/ci.yml` добавить верхнеуровневый `permissions: contents: read` и зафиксировать `actions/checkout` и `astral-sh/setup-uv` по полным commit SHA.
2. В `Dockerfile` поддержать воспроизводимую установку по `uv.lock` (с проверкой хэшей транзитивных пакетов) и добавить `ARG VCS_REF` → `LABEL org.opencontainers.image.revision="${VCS_REF}"`; в `docker-compose.yml` указывать явную версию `sobolevp/onecdc:2.5.0` (с комментарием о фиксации `@sha256:...` в продакшене).

#### Критерии приемки исправлений
- Состав Python-пакетов внутри собранного Docker-образа детерминированно совпадает с `uv.lock`; workflow CI работает с минимальным токеном `contents: read` и SHA-закреплёнными Actions.

---

## 4. Полная матрица верификации внешних отчётов

### 4.1. Верификация функционального отчёта ([report.md](file:///J:/onecdc/audit/onecdc_250_pg16_53a1330/report.md))

Каждая из **28 пронумерованных находок (`#01..#28`)** и **3 дополнительных замечаний по 1С BSL** из внешнего отчёта проверена по исходному коду `onecdc 2.5.0`, зависимостям (`dbmerge 2.10.0`, `xmltodict 1.1.1`) и документации проекта:

| № внеш. | Тема во внешнем отчёте | Вердикт проверки | Куда включено в наш отчёт и технические примечания верификации |
|---|---|---|---|
| **#01** | `UNLOGGED` `tmpkeys_*` усекается при crash-recovery PG → массовый `mark_missing` | **Подтверждено** | Включено как новая критическая находка **[F-17]** (добавлена проверка `pg_postmaster_start_time()` на случай `collected == 0`). |
| **#02** | `drop_orphaned_keys_tables`: `LIKE 'tmpkeys_%'` и нестрогий срез удаляют чужие таблицы | **Подтверждено** | Интегрировано в **[F-12]** (вместе с найденными нами ошибкой часовых поясов `TimeZone` и гонкой `tuple concurrently updated`). |
| **#03** | `_full_load_lease_guard` проверяет `held_objects()` всех потоков и подвержен ABA по `owner` | **Подтверждено** | Уже было найдено нами в **[F-01]**; карточка **F-01** дополнена уникальным токеном прогона (`claim_token`) против внутрипроцессного ABA. |
| **#04** | Потеря захвата молча отбрасывает страницы (`EXISTS = FALSE`), но закрывает прогон `completed` | **Подтверждено** | Полностью совпало с нашей находкой **[F-01]** (п. 2 и п. 4, включая «воскрешение» протухшего heartbeat). |
| **#05** | `mark_missing` и `mark_orphaned_table_part` выполняются без SQL-fencing | **Подтверждено** | Полностью совпало с нашей находкой **[F-01]** (п. 3). |
| **#06** | Ретрай неподтверждённого пакета CDC (`A → B → A`) не поднимает `merged_on` даже при `always_touch=True` | **Подтверждено** | Включено как новая критическая находка **[F-18]** (особенно актуально для всех регистров и ТЧ, где нет `DataVersion`). |
| **#07** | Два потока на одном `Replicator` одновременно проходят `Lease.acquire` (`owner == self.owner`) | **Подтверждено** | Включено в новую находку **[F-24]** (п. 1 — защита через non-blocking `self._cdc_lock`). |
| **#08** | Atom `<a:entry>` с префиксом пространства имён превращает выдачу в 0 строк → `mark_missing` | **Подтверждено с оговоркой** | Нативная 1С 8.3–8.5 не ставит префикс на Atom, но при модификации XML прокси/шлюзом риск реален — включено как защитное ужесточение **[F-25]**. |
| **#09** | Три пропущенных `self._is_cdc` в `DataReader._get_register_records` | **Подтверждено** | Включено как новая находка **[F-19]** (порча движений строкой `LineNumber=0`, вечный `NoKeyError` и пропуск пустого `RecordSet`). |
| **#10** | `/$metadata` без проверки EDMX: HTTP 200 HTML обнуляет метаданные (удаления теряются за 1 цикл) | **Подтверждено** | Уже было в **[F-05]**; карточка **F-05** дополнена доказательством потери `at:deleted-entry` уже на **1-м цикле** (а также нашим кейсом нескольких `<Schema>`). |
| **#11** | `xmltodict.parse` со `strip_whitespace=True` режет значимые пробелы в строках и PK | **Подтверждено с уточнением фикса** | Включено в **[F-22]** (п. 1) с важным уточнением: при `strip_whitespace=False` необходимо игнорировать пробельный `#text` у контейнеров коллекций и делать `.strip()` для нестроковых типов. |
| **#12** | `_scalar_property_value` отвергает `<d:Code m:type="Edm.String"/>`, оставляя старое значение в БД | **Подтверждено** | Включено в **[F-22]** (п. 2). |
| **#13** | Режим автоподсказки узла (`queue_guid=""`) блокируется `_claim_node()` в `run_once` / CLI | **Подтверждено** | Включено как новая находка **[F-20]**. |
| **#14** | `db_temp_schema` (`ONECDC_DB_TEMP_SCHEMA`) не создаётся автоматически (`InvalidSchemaName`) | **Подтверждено** | Включено как новая находка **[F-21]**. |
| **#15** | `request_full_load()` ставит в очередь табличные части → вечный цикл ошибок в `run_forever` | **Подтверждено** | Включено как новая находка **[F-23]**. |
| **#16** | `lease_engine()` теряет `connect_args` (`search_path`, SSL) и `creator` исходного `Engine` | **Подтверждено** | Полностью совпало с нашей находкой **[F-14]**; дополнено примером с `options="-c search_path=..."` при `db_schema=None`. |
| **#17** | `NameMapper.prefetch()` обходит проверку `RESERVED_FIELD_NAMES` | **Подтверждено** | Полностью совпало с нашей находкой **[F-04]** (п. 1). |
| **#18** | Поле с именем `'Ь'` / `'Ъ'` транслитерируется в `""` и роняет `DBWriter.save` с `ArgumentError` | **Подтверждено** | Интегрировано в **[F-04]** (п. 3). |
| **#19** | `align_merge_timestamps` роняет view с `PUBLIC`/кавычками и теряет `reloptions` (`security_invoker`) | **Подтверждено** | `PUBLIC`, кавычки ролей и `WITH GRANT OPTION` уже были в **[F-02]**; карточка **F-02** дополнена сохранением `c.reloptions` (`security_invoker`), колоночных ACL/комментариев и триггеров. |
| **#20** | `_MERGE_TIMESTAMPS_CHECKED.add(seen)` ставится до запроса/DDL и пропускает миграцию при ретрае | **Подтверждено** | Полностью совпало с нашей находкой **[F-02]** (п. 4). |
| **#21** | `DBWriter._retire_table` не очищает `self._indexed_tables`, оставляя новую таблицу без индекса `merged_on` | **Подтверждено** | Полностью совпало с нашей находкой **[F-11]** (п. 1). |
| **#22** | `ZakazyKlientovGrouped*` удаляет данные других заказов в старой группе `(Number, Year)` / `('', 0)` | **Подтверждено** | Полностью совпало с нашей находкой **[F-03]**. |
| **#23** | Обход `max_response_bytes` в `read_date_bound`, `/$metadata` и `raise_for_status` (`response.text`) | **Подтверждено** | Интегрировано в **[F-09]** (`read_date_bound`, `raise_for_status`) и **[F-05]** (`/$metadata`). |
| **#24** | `_check_period_bound` пропускает `str`, вызывая расхождение OData `$filter` и SQL `_marking_scope` | **Подтверждено** | Полностью совпало с нашей находкой **[F-10]** (п. 1). |
| **#25** | `OverflowError` дат при `date_to=date.max` и при шаге окна `cursor - 30d` возле `0001-01-01` | **Подтверждено** | Интегрировано в **[F-09]** (п. 3 — `0001-01-01` / `9999-12-31` в `_load_by_windows`) и **[F-10]** (п. 2 — `date.max`). |
| **#26** | Ложный `mark_missing_performed = true` в логе БД при раннем отказе `_mark_missing_rows` | **Подтверждено** | Интегрировано в **[F-16]** (п. 1). |
| **#27** | Отрицательный `time.sleep` в `StopSignal.wait()` роняет цикл репликации/cron вне `try/except` | **Подтверждено** | Включено в новую находку **[F-24]** (п. 2). |
| **#28** | Квадратичное сканирование `self._claims` в `NameMapper.prefetch` на каждом обновлении `$metadata` | **Подтверждено** | Полностью совпало с нашей оптимизацией **[PERF-03]** (дополнено замером из пробы `#28`). |
| **BSL 1–3** | Усечение кода в `УникальныйКодУзла`, `ХранилищеОбщихНастроек.Сохранить` и гонка переносов дросселя | **Подтверждено** | `ХранилищеОбщихНастроек` уже было в **[F-15]**; карточка **F-15** дополнена дефектом `УникальныйКодУзла` и блокировкой `БлокировкаДанных` в дросселе. |

> [!NOTE]
> Помимо всех подтверждённых пунктов функционального внешнего отчёта, наш аудит выявил ряд крупных проблем, **отсутствовавших в нём**: поломку `request_full_load` и `runner_marts.py` на пустом `ONECDC_DB_SCHEMA=` из штатного `.env.example` и жёсткий `'public'` в витринах (**F-06**), перезапись `SIGTERM`/`SIGINT` в `config/runner.py` с неотключаемым `FullLoadCron` (**F-07**), двойной запуск и DST-сдвиг `FullLoadCron` (**F-08**), отключение дробления окна `start <= oldest`, каскад OOM на дырах истории и необратимую деградация от `502/503/504` (**F-09**), лишнюю вторую выгрузку всей таблицы при `or key_changed` (**F-11**), маскировку `SQLAlchemyError` под сбой `$metadata` и 3-колоночные таблицы из `deleted-entry` (**F-13**), утечку пула `MergeTracker` в `mode=once` (**F-14**), регистрацию неподдерживаемых классов кнопкой пробной выгрузки в `onecdc.epf` (**F-15**), ложное удаление по полю `Active` вне регистров и отсутствие таймаутов `docker-supervisor.py` (**F-16**), прямую утечку пароля БД в `_check_engine()` (**F-26**), а также системный стек ускорения **PERF-01, PERF-02, PERF-04, PERF-05, PERF-06**.

---

### 4.2. Верификация отчёта аудита безопасности ([security_2.5.0_53a1330.md](file:///J:/onecdc/audit/security_2.5.0_53a1330.md))

Отчёт `security_2.5.0_53a1330.md` структурирован как **10 областей контроля допуска к промышленной эксплуатации (`S01..S10`)** и **9 прикладных мер внедрения**. Мы проверили каждую область и каждую меру на предмет того, что является **реальным дефектом/недоработкой кодовой базы и поставки репозитория**, а что — **by-design решением или чисто эксплуатационной настройкой инфраструктуры заказчика**:

| Контроль | Что проверено по коду ревизии `53a1330` | Вердикт по коду и поставке | Где учтено в нашем отчёте / статус |
|---|---|---|---|
| **S01. Защита каналов (TLS)** | Запрет userinfo в OData URL (`replicator.py:217`), `Utf8BasicAuth` (`common_functions.py:83`) и однократный `WARNING` при `http://` (`replicator.py:254`) — работают штатно (*by design*, см. `PLAN.md:35`). Однако **`lease_engine()` теряет `connect_args`**, молча отключая `sslmode=verify-full` и `sslrootcert` на служебном пуле! | **Подтверждён кодовый дефект пула + экспл. мера** | Потеря TLS-параметров в `lease_engine()` включена в **[F-14]**. Выпуск сертификатов HTTPS/`verify-full` и проверка TLS до ClickHouse — эксплуатационный контур развёртывания. |
| **S02. Доступ к секретам** | `docker-supervisor.py:57` передаёт общее окружение `runner.py` и `runner_marts.py` (витрины видят пароль 1С, CDC видит пароль ClickHouse); нет поддержки `*_FILE` в CLI/`runner*.py`; в `docker-compose.yml:23` оставлен литерал `user:pass@` в `ONECDC_DB_URL`. | **Подтверждено** | Включено в новую карточку безопасности **[F-27]** (пп. 1–2). |
| **S03. Полномочия в 1С** | Назначение ролей в 1С — зона администратора ИБ, но в самом коде `onecdc-form-module.bsl` (`:601, :648, :710, :769`) массовый сброс очередей и глобальная перезапись публикации OData выполняются **без записи в `ЖурналРегистрации` 1С** (хотя `S03` требует фиксировать инициатора, узел и объём). | **Подтверждён пробел аудита в BSL + экспл. мера** | Добавлено в **[F-15]** (п. 5 — запись событий в `ЖурналРегистрации` 1С). Матрица ролей 1С — эксплуатационная мера. |
| **S04. Границы доступа в PostgreSQL** | Подтверждены две реальные кодовые преграды для разделения ролей БД: (1) `MartHandler.setup()` в `zakazy_klientov*.py` выполняет `CREATE INDEX` на исходных таблицах репликатора, требуя прав **владельца** таблиц источника; (2) `lease_engine()` теряет `search_path` из `connect_args` (`options`), а `align_merge_timestamps` сбрасывает `security_invoker=true` на представлениях! | **Подтверждено** | Индексы на таблицах источника выделены в **[F-28]**; потеря `search_path` в `lease_engine` — в **[F-14]**; сброс `security_invoker` и прав `PUBLIC`/кавычек при пересоздании view — в **[F-02]**. |
| **S05. Содержание и хранение журналов** | Номера строк в `S05` смещены на ~12 строк относительно HEAD, но факты подтверждены, а сверх них найдена **прямая утечка пароля БД в `_check_engine()` (`replicator.py:313`)**! Кроме того, отсутствие `hide_parameters=True` + `logger.exception` в `_log_failure` выводит полные строки ПДн/сумм при `DataError`/`IntegrityError` на уровне `INFO`, а `parse_odata`/`raise_for_status` печатают фрагменты тела ответа на `ERROR`. (Лог значений в `_convert_value` на `DEBUG` — *by design*). | **Подтверждено (+ найдена прямая утечка пароля)** | Включено в новую карточку безопасности **[F-26]** (пп. 1–3). Настройка ротации драйвера логов Docker и внешней SIEM — эксплуатационная мера. |
| **S06. Копии данных** | Мягкое удаление `is_deleted_or_empty` и архивация `_Old_<hash>` — *by design* (`README.md`, `README_DB.md`). В `tests/record_1c.py:121` защита `--yes` есть. Однако в `tests/test_live_odata_traffic.py:36,185` подтверждено создание `/tmp/{schema}-restore.json` без прав `0600` и **без удаления файла после подтверждённого восстановления**! | **Подтверждён дефект файла восстановления + экспл. учёт** | Защита `0600` и автоудаление `/tmp/*-restore.json` после успешного отката включены в **[F-26]** (п. 4). Регламент хранения `_Old_`-таблиц и шифрования бэкапов — эксплуатационная мера. |
| **S07. Контейнер и управление** | Запуск от `cdc` (`uid 1000`) и том `./config:/config:ro` подтверждены. В `docker-supervisor.py:16,65-69` обнаружено окно TOCTOU между `server.bind('/tmp/onecdc-control.sock')` и `os.chmod(..., 0o600)` в общедоступном `/tmp` (плюс отсутствие таймаутов остановки из **F-16**). | **Подтверждено** | Атомарное создание сокета в приватном каталоге `0700` под `umask(0o077)` включено в **[F-27]** (п. 3); таймауты и `kill()` супервизора — в **[F-16]**. |
| **S08. Происхождение сборки и CI** | Полностью подтверждено: `Dockerfile` ставит `pip install "onecdc[...]"` с PyPI без `uv.lock`/хэшей на плавающем теге `python:3.13-slim`, `docker-compose.yml` использует `:latest`, а `.github/workflows/ci.yml` не задаёт `permissions: contents: read` и использует теги `@v4`/`@v5` вместо полных commit SHA. | **Подтверждено** | Включено в новую карточку безопасности **[F-29]**. |
| **S09. Целостность и восстановление** | Опирается на находки `#01..#07` и `#14` функционального отчёта (потеря `UNLOGGED`-ключей при рестарте PG, уборка `tmpkeys_*`, SQL-fencing, `always_touch` при повторе пакета, `_cdc_lock`, создание `db_temp_schema`). Рекомендация `S09` и `PLAN.md` перевести `tmpkeys_*` в обычную WAL-таблицу подтверждена. | **Подтверждено** | Полностью покрыто карточками **[F-01]**, **[F-12]**, **[F-17]** (дополнена переводом `tmpkeys_*` в обычную таблицу), **[F-18]**, **[F-21]**, **[F-24]**. |
| **S10. Доступность и лимиты ресурсов** | Потоковый лимит `read_within_limit` работает на основных запросах, но обходится в `read_date_bound`, `/$metadata` и `raise_for_status` (`#23`), а сами параметры `max_response_bytes` и `request_timeout` недоступны через переменные `ONECDC_*` в CLI и `runner.py` (`README_ENV.md:133`). | **Подтверждено** | Обход лимитов памяти покрыт в **[F-05]** и **[F-09]**; проброс `ONECDC_MAX_RESPONSE_BYTES` и `ONECDC_REQUEST_TIMEOUT` в CLI/`runner.py` включён в **[F-27]** (п. 4). |

---

## 5. План увеличения скорости работы и повышения стабильности (без догадок — верифицировано по коду библиотек)

> [!TIP]
> Каждое предложение ниже проверено по фактическому исходному коду `onecdc 2.5.0` и установленных в `uv.lock` зависимостей (`dbmerge 2.10.0`, `xmltodict 1.1.1`, `SQLAlchemy 2.x`, `requests`). Ни одно предложение не опирается на предположения о недокументированном поведении 1С или сторонних пакетов.

```mermaid
flowchart LR
    subgraph Net["1. Сеть и XML (1С OData)"]
        P4["PERF-04: Изолированные requests.Session<br/>(Keep-Alive TCP/TLS на поток)"]
        P2["PERF-02: Прямой разбор bytes в xmltodict<br/>(без bytes -> str -> bytes)"]
    end
    subgraph Mem["2. Память и структуры Python"]
        P6["PERF-06: Быстрый путь DataObject.add_records<br/>(-50% итераций на строку)"]
        P1["PERF-01: Колоночный dict[str, list] в dbmerge<br/>(0 аллокаций row-dict)"]
        P3["PERF-03: O(1) быстрый выход в NameMapper.prefetch<br/>(мс вместо 40-320 млн итераций)"]
    end
    subgraph DB["3. Запись и надёжность PostgreSQL"]
        P5["PERF-05: pyarrow для C++ CSV COPY<br/>(и включение COPY на Python 3.10-3.11)"]
        S1["STAB-01..04: Fencing + защита UNLOGGED,<br/>фильтр 502/503/504, supervisor, env"]
    end
    P4 --> P2 --> P6 --> P1 --> P5
    P3 --> DB
    S1 --> DB
```

---

### [PERF-01] Прямая передача колоночного словаря `DataObject` (`dict[str, list]`) в `dbmerge` вместо создания `N` словарей строк и обратного транспонирования

- **Целевой участок**: [db_writer.py](file:///J:/onecdc/src/onecdc/db_writer.py#L199-L250), [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L135-L178).
- **Проверка реальности по коду**:
  1. `DataObject` в `onecdc` **уже хранит данные поколоночно** в виде `self.data: dict[str, list]`.
  2. Сейчас `DBWriter.save()` вызывает `data_object.to_records_mapped(col_map)`, который транспонирует колонки через `zip(*cols)` и аллоцирует **`N` отдельных Python-словарей** (`list[dict]`). На пачке 50 000 строк × 40 колонок это 50 000 хэш-таблиц `dict` (~20–30 МБ лишней памяти).
  3. Исходный код `dbmerge 2.10.0` (`dbmerge/dbmerge.py:685`, `dbmerge/_chunks.py:117-121`) **штатно принимает `dict[str, list]`** (`self.type_of_data = 'dict of list'`). Более того, при передаче `list[dict]` сам `dbmerge` выполняет обратное транспонирование `{f: [row.get(f) for row in rows] for f in fields}` (`N × M` поисков в словаре!), тогда как для `'dict of list'` делает мгновенный C-срез списка `{f: data[f][begin:end] for f in fields}`!
- **Конкретное изменение**: в `DBWriter.save()` формировать `columns = {col_map.get(k, k): v for k, v in data_object.data.items()}` (`O(M)` без копирования списков значений) и передавать `data=columns` напрямую в `dbmerge(...)`, сохранив `DataObject.to_records_mapped` для обратной совместимости публичного API.
- **Эффект**: устранение `N` аллокаций `dict` и `2 × N × M` операций хэширования на каждом `save()`, снижение пикового потребления RAM и пауз GC.

---

### [PERF-02] Устранение двойной перекодировки `bytes → str → bytes` на входе `xmltodict.parse()` и раннее освобождение буферов ответа

- **Целевой участок**: [common_functions.py](file:///J:/onecdc/src/onecdc/common_functions.py#L387-L408), [change_reader.py](file:///J:/onecdc/src/onecdc/change_reader.py#L115-L137), [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L430-L453), [metadata_reader.py](file:///J:/onecdc/src/onecdc/metadata_reader.py#L530-L538).
- **Проверка реальности по коду**:
  1. Исходный код `xmltodict.py` (строки 366–399) при получении `str` **немедленно кодирует строку обратно в `bytes`**: `if isinstance(xml_input, str): xml_input = xml_input.encode('utf-8')`, передавая `bytes` сишному `pyexpat`!
  2. Сейчас `ChangeReader.read_changes()` и `DataReader._get_within_limit()` собирают `body: bytes` (например, 200 МБ UTF-8), декодируют в кириллическую UCS-2 `str` (**~300–350 МБ**), а `xmltodict.parse` тут же создаёт третью копию `bytes` ещё на **200 МБ**, причём локальные ссылки `body`, `feed` и `change_entries` удерживаются в стеке до конца метода.
- **Конкретное изменение**: передавать `body: bytes` напрямую в `xmltodict.parse(body, ...)` внутри `parse_odata` (декодируя лишь префикс `body[:120]` при формировании текста `ODataFormatError`) и обнулять ссылки `body = b''`, `feed = None`, `change_entries = []` сразу после перехода к `DataObject` до старта записи в PostgreSQL.
- **Эффект**: сокращение пиковой памяти на крупных пакетах `SelectChanges` и страницах `full_load` на **~2× размера ответа** (сотни МБ экономии RAM, прямая защита от OOM-kill контейнера) и экономия двух проходов перекодировки UTF-8 ↔ UCS-2.

---

### [PERF-03] Устранение квадратичного обхода `O(Objects × TotalClaims)` в `NameMapper.prefetch()` и единая bulk-транзакция первичной регистрации имён

- **Целевой участок**: [name_mapper.py](file:///J:/onecdc/src/onecdc/name_mapper.py#L189-L231), [metadata_reader.py](file:///J:/onecdc/src/onecdc/metadata_reader.py#L676-L680) (совпадает с подтверждённым пунктом `#28` внешнего отчёта).
- **Проверка реальности по коду**:
  На каждом обновлении `$metadata` (включая плановое каждые `30` циклов CDC) `MetadataReader._sync_objects()` вызывает `mapper.prefetch(...)` для каждого объекта и табличной части. Внутри `prefetch()` **до** проверки того, есть ли вообще незакэшированные поля, выполняется полный линейный скан всего словаря `self._claims.items()`. Уже на `1 000` объектах × `40` полях это `40 000 000` итераций (~1,3 с чистого CPU под GIL на холостом обновлении без единого нового поля), а на крупной ERP (`4 000` сущностей/ТЧ × `80 000` полей) — **`320 000 000` итераций** на каждом перечитывании `$metadata`, плюс тысячи отдельных транзакций `engine.begin()` при первом старте!
- **Конкретное изменение**:
  1. В `NameMapper.prefetch()` под `self._lock` сначала проверять `missing = [s for s in dict.fromkeys(source_names) if (scope, s) not in self._claims]` с мгновенным выходом `if not missing: return`, а занятые идентификаторы хранить в индексе `self._taken_by_scope: dict[str, set[str]]` (`O(1)` доступ).
  2. Выполнять первичное закрепление имён всех объектов и полей в `_sync_objects` пакетным методом `prefetch_many(...)` в одной транзакции (пачками по 5 000 строк).
- **Эффект**: ускорение плановой сверки `$metadata` с секунд блокировки GIL до **2–5 мс** (~500–1000×) и ускорение холодного старта в десятки раз.

---

### [PERF-04] Потокоизолированные `requests.Session` (HTTP Keep-Alive и пул TCP/TLS-соединений к веб-серверу 1С)

- **Целевой участок**: [change_reader.py](file:///J:/onecdc/src/onecdc/change_reader.py), [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py), [metadata_reader.py](file:///J:/onecdc/src/onecdc/metadata_reader.py), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py).
- **Проверка реальности по коду**: сейчас каждый `requests.get`/`post` открывает новое TCP/TLS-соединение (3 соединения на цикл CDC, сотни последовательных TLS-рукопожатий на `full_load`). При этом `ChangeReader` принадлежит одному потоку CDC, а `Replicator._load_object()` уже создаёт отдельный экземпляр `DataReader` на каждый прогон `full_load` внутри одного рабочего потока.
- **Конкретное изменение**: хранить собственный `self._session = requests.Session()` в каждом `ChangeReader` (закрывая в `Replicator.close()`) и в каждом одноразовом `DataReader` (закрывая через `ExitStack` в `_load_object()`), а в `MetadataReader` использовать сессию под существующим `self._lock`.
- **Эффект**: полное переиспользование TCP/TLS Keep-Alive на всех страницах выгрузки и между запросами CDC при нулевом разделении `Session` между потоками.

---

### [PERF-05] Включение `pyarrow` в Docker-образ и профиль для Python <3.12 ради C++-ускорения `COPY` и сохранения `COPY` на Python 3.10–3.11

- **Целевой участок**: [Dockerfile](file:///J:/onecdc/Dockerfile#L28), [pyproject.toml](file:///J:/onecdc/pyproject.toml#L45-L55).
- **Проверка реальности по коду `dbmerge/_bulk_load.py` (строки 41–49, 179–189)**:
  1. На **Python 3.10–3.11** (поддерживаемых `requires-python = ">=3.10"`) в стандартном модуле `csv` нет `csv.QUOTE_NOTNULL`, поэтому без `pyarrow` `dbmerge` **полностью отключает `COPY ... FROM STDIN`** и откатывается на медленный `executemany INSERT`!
  2. На **Python 3.12+ (`Dockerfile` на 3.13)** установка `pyarrow` переключает сериализацию CSV с однопоточного Python-цикла `csv.writer` на C++-реализацию `pyarrow.csv.write_csv`, принимающую готовые колоночные списки из **PERF-01** (`pa.Table.from_pydict`).
- **Конкретное изменение**: добавить `"pyarrow>=15.0.0; python_version < '3.12'"` в extra `postgres` (и extra `arrow`), а также включить `pyarrow` в `Dockerfile`.
- **Эффект**: сохранение быстрого протокола PostgreSQL `COPY` для всех пользователей Python 3.10–3.11 и многократное ускорение подготовки CSV на больших страницах в Docker.

---

### [PERF-06] Сокращение на ~50% итераций в горячем цикле `DataObject.add_records()`, `$select` в `read_date_bound()` и троттлинг служебных запросов к `pg_class`

- **Целевой участок**: [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L146-L163), [data_reader.py](file:///J:/onecdc/src/onecdc/data_reader.py#L491-L496), [replicator.py](file:///J:/onecdc/src/onecdc/replicator.py#L1895-L1901).
- **Проверка реальности по коду**:
  1. В `DataObject.add_records()` подсчёт числа встреченных существующих колонок `seen_existing == num_existing_cols` в первом цикле позволяет за `O(1)` пропускать второй цикл поиска отсутствующих ключей на >99,9% строк (1С отдаёт однородный набор тегов — экономия ~3 млн итераций на каждые 50 000 строк × 60 полей).
  2. В `DataReader.read_date_bound()` добавление `$select=<date_field>` избавляет 1С от сериализации всех ТЧ и `Base64Data` документа ради чтения одной даты.
  3. Троттлинг `drop_orphaned_keys_tables()` до 1 раза в час убирает лишние обращения к `pg_class` перед каждым `full_load`.

---

### [STAB-01 .. STAB-04] Сводка мер повышения эксплуатационной стабильности

| ID | Мера повышения стабильности | Основание в коде и ожидаемый эффект |
|---|---|---|
| **STAB-01** | **Персональный токен fencing прогона, запрет «воскрешения» `FullLoadClaim`, проверка целостности `UNLOGGED` `tmpkeys_*` и принудительный touch в CDC при `always_touch=True`** (**F-01**, **F-17**, **F-18**) | Полностью закрывает все сценарии тихой потери/порчи данных при сетевых паузах >90 с, аварийных рестартах PostgreSQL посреди `full_load` и повторах неподтверждённых пакетов CDC `A → B → A` |
| **STAB-02** | **Отделение транзиентных HTTP `502 / 503 / 504` от `_page_too_heavy`, защита `/$metadata` и `_get_register_records`, изоляция `SQLAlchemyError`** (**F-05**, **F-09**, **F-13**, **F-19**, **F-25**) | Исключает вечную деградацию к `batch_size=1` после кратковременного `502`, потерю `deleted-entry` при ответе шлюза на `/$metadata` и порчу движений регистров в CDC |
| **STAB-03** | **Сквозная остановка в `config/runner.py`, защита `StopSignal.wait()`, `_cdc_lock` и grace-таймаут с `kill()` в `docker-supervisor.py`** (**F-07**, **F-16**, **F-24**) | Гарантирует остановку `FullLoadCron` на границе страницы, исключает падение фоновых циклов на отрицательном `sleep` и вечное зависание `runner --restart` |
| **STAB-04** | **Автосоздание `db_temp_schema`, нормализация `.env.example`, работа `queue_guid=""` в `run_once`, фильтрация ТЧ в `request_full_load` и наследование `connect_args` в `lease_engine`** (**F-06**, **F-14**, **F-20**, **F-21**, **F-23**) | Устраняет отказы первого запуска по официальной документации, бесконечные ретраи на табличных частях и проблемы с `search_path`/SSL в пуле аренды |

---

## 6. Рекомендуемая очерёдность исправлений и внедрения

| Этап | Задачи | Фокус этапа |
|---|---|---|
| **Этап 1 (Критическая целостность данных)** | **F-01**, **F-17**, **F-18**, **F-03**, **F-04**, **F-05**, **F-19**, **F-25** | Исключение всех сценариев тихой потери или порчи данных: сквозной fencing с `claim_token`, перевод `tmpkeys_*` в обычную таблицу + контроль целостности, гарантированный подъём `merged_on` при ретрае CDC во время `full_load`, сохранение чужих заказов в витринах, защита служебных/пустых имён колонок, валидация `/$metadata` и регистров в CDC |
| **Этап 2 (Безопасность секретов, логов, привилегий БД и поставки)** | **F-26**, **F-27**, **F-28**, **F-29** (в связке с **F-02**, **F-14**, **F-15**) | Закрытие утечки пароля в `_check_engine()` и SQL-параметров (`hide_parameters=True`), редактирование `ERROR`-логов, поддержка `*_FILE`-секретов, изоляция секретов и сокета в `docker-supervisor.py`, совместимость витрин с `SELECT`-only ролью, сохранение TLS/`search_path` в `lease_engine` и `security_invoker` на view, воспроизводимая сборка Docker по `uv.lock` и пин SHA в CI |
| **Этап 3 (Надёжность БД, миграций, схем и CLI/API)** | **F-02**, **F-06**, **F-11**, **F-12**, **F-13**, **F-14**, **F-20**, **F-21**, **F-22**, **F-23** | Автосоздание `db_temp_schema`, работа `queue_guid=""` в `run_once`, фильтрация ТЧ в `request_full_load`, сохранение `PUBLIC`/`reloptions` при миграции view, сохранение значимых пробелов и пустых `m:type`-скаляров, строгий фильтр `tmpkeys_*` |
| **Этап 4 (Алгоритмы окон, расписания, сигналы, Docker и 1С BSL)** | **F-07**, **F-08**, **F-09**, **F-10**, **F-15**, **F-16**, **F-24** | Дробление окна `start <= oldest`, защита от `OverflowError` возле `0001-01-01`/`date.max` и лимит памяти в `read_date_bound`, устойчивость к `502/503/504`, точный `FullLoadCron`, `_cdc_lock`, `StopSignal.wait`, сигналы `runner.py`, таймауты `docker-supervisor.py` и правки обоих `.bsl`-модулей (включая аудит в `ЖурналРегистрации`) |
| **Этап 5 (Производительность и снижение памяти)** | **PERF-01**, **PERF-02**, **PERF-03**, **PERF-04**, **PERF-05**, **PERF-06** | Снижение пикового потребления RAM в ~1.8–2× на больших XML-ответах, прямая колоночная передача в `dbmerge`, `pyarrow` C++ `COPY`, мгновенная плановая сверка `$metadata` и HTTP Keep-Alive к 1С |
