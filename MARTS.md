# Витрины dbmerge — beta

Требуется `dbmerge >= 2.10.0`. Журнал записей и состояние витрин ведёт dbmerge.

## Переход со старых обработчиков OneCDC

1. Остановите старые обработчики и дождитесь завершения их проходов.
2. Переведите код на `dbmerge.MartHandler`: укажите `sources` и `destination`,
   используйте общий с репликатором журнал и запускайте `run_forever()` или `run_once()`.
3. После готовности источников выполните полную пересборку. Сигналы, отметки прогресса
   и состояние из старых таблиц OneCDC автоматически не переносятся.

`onecdc_handlers` и `onecdc_writes_in_process` больше не используются. OneCDC не удаляет
существующие таблицы при старте. После перехода, когда старые процессы остановлены и
возврат к ним не нужен, администратор может удалить обе таблицы из схемы репликации.

**Обновление существующих витрин dbmerge.** Остановите старые процессы и дождитесь
окончания проходов до запуска новых на том же журнале. При переходе с 2.8.x dbmerge
переносит сохранённые отметки в `dbmerge_marts`, а незавершённую пересборку ставит в очередь
с первого блока, если её не заменил новый запрос.
Подробнее в [журнале изменений dbmerge](https://github.com/pavel-v-sobolev/dbmerge/blob/2.10.0/CHANGELOG.md).

## Журнал репликатора

По умолчанию Replicator создаёт собственный `MergeTracker` в `db_schema`.
Он доступен как `rep.tracker` и закрывается вместе с репликатором. Если витрины
используют этот tracker, остановите их до `rep.close()`.

Чтобы хранить журнал отдельно от основных таблиц onecdc, передайте внешний
tracker со своей схемой:

```python
from dbmerge import MergeTracker
from onecdc import Replicator

# engine, odata_url и auth задаёт приложение; схема service уже существует.
with (
    MergeTracker(engine, schema="service") as tracker,
    Replicator(odata_url=odata_url, odata_auth=auth, engine=engine,
               db_schema="source", tracker=tracker) as rep,
):
    rep.full_load("Catalog_Контрагенты")
```

Для CDC также задайте `exchange_name` и `queue_guid`. Перед закрытием журнала
остановите всех его пользователей: репликаторы, фоновые загрузки и витрины.
В примере `service.dbmerge_tracking` хранит журнал, а данные и собственные
служебные таблицы onecdc остаются в схеме `source`. Внешний tracker не закрывается
при `rep.close()`. Для нескольких репликаторов и витрин удобно явно передавать
один общий tracker либо использовать один и тот же журнал из разных процессов.
В журнал попадают merge изменений, страницы полной загрузки и пометка пропавших
строк, включая осиротевшие табличные части. Операция с нулевым результатом может быть записана, но не считается изменением.
Категория операции (`scope`) — `changes` или `full_load`.
Все процессы записи источников должны использовать этот журнал: запись мимо него
не даёт витринам сигнала и не удерживает безопасную границу окна.

## Витрины принадлежат dbmerge

Витрина и её раннер не зависят от onecdc: импортируйте `MartHandler`,
`MartContext`, `MergeTracker` и функции управления напрямую из `dbmerge`.
OneCDC нужен только как производитель данных и записей общего журнала.
Репликатор и витрина могут работать в разных процессах, но должны видеть один
журнал. `tracker.schema` задаёт служебную схему; `destination` и `sources` —
бизнес-схемы `(schema, table)`.

Автономные примеры PostgreSQL и ClickHouse, блочная пересборка и раннер находятся
в [examples dbmerge 2.10.0](https://github.com/pavel-v-sobolev/dbmerge/tree/2.10.0/examples).
Контракт этой версии описан в [TRACKING_AND_MARTS.md](https://github.com/pavel-v-sobolev/dbmerge/blob/2.10.0/TRACKING_AND_MARTS.md).

В [config/runner_marts.py](config/runner_marts.py) все примеры отключены. Раскомментируйте импорт
и нужные классы в `POSTGRES_MARTS` или `CLICKHOUSE_MARTS`. Можно включить оба списка.
В Docker скрипт запускается вместе с `runner.py`, вне контейнера — `python config/runner_marts.py`.
После изменения списка витрин или кода обработчика выполните `docker exec onecdc marts --restart`.
Команда запускает и первую витрину без остановки CDC. Это не пересборка данных: для неё есть `marts --rebuild КЛАСС`.
Укажите те же `ONECDC_DB_URL` и `ONECDC_DB_SCHEMA`, что и у репликатора.
Все четыре примера `ZakazyKlientov*` используют `dbmerge.MartHandler` и передают
`SELECT` напрямую через `source_query` и при пересборке, и при обработке изменений.
`setup` не создаёт представлений.
Ранее созданные представления примеры больше не используют и автоматически не удаляют.
Они получают открытый tracker в конструкторе; каждая merge-запись явно передаёт
`tracker=context.tracker, lease_handle=context.lease_handle`.
PostgreSQL: `ZakazyKlientov(engine, tracker=tracker, schema="source")`.
ClickHouse: `ZakazyKlientovClickHouse(engine, clickhouse, "onecdc_pg",
tracker=tracker, schema="source")`. Классы `Grouped` настраиваются так же.
Схема источников PostgreSQL одновременно задаёт схему витрин PostgreSQL и логическую
идентичность витрин ClickHouse; физическая база ClickHouse задаётся аргументом `database`.
Междвижковая аренда не является атомарным SQL-fencing в ClickHouse.

```python
from dbmerge import MergeTracker
from config.handlers import ZakazyKlientov

with MergeTracker(engine, schema="service") as tracker:
    mart = ZakazyKlientov(engine, tracker=tracker, schema="source")
    mart.run_once(rebuild=True)   # загрузить историю после готовности источников
    mart.run_once()               # один обычный проход
    # mart.run_forever(poll_interval=60)
```

Приложение создаёт tracker до старта циклов и закрывает его после их остановки.
Для прямого управления циклом создайте `loop = mart.loop()` и гарантируйте
`loop.close()` в `finally`.
При непрерывном запуске `run_forever()` закрывает цикл на выходе.

## Явные аренды

Merge по умолчанию не арендует destination; mart по умолчанию координирует
setup, rebuild и changes. `lease_options=None` отключает координацию mart.
В callback, который пишет через dbmerge, явно передавайте аргументы
`tracker=ctx.tracker, lease_handle=ctx.lease_handle` конструктору merge.

`lease_options=LeaseOptions(...)` получает новую аренду, `lease_handle=...`
заимствует одно уже полученное владение без acquire/release. Вместе они
недопустимы. Неявного наследования аренды нет. Старые `lease=`, `with_lease=`
и `run_mart` удалены из beta API. `onecdc.marts` оставлен только для
совместимых импортов классов и функций управления, без адаптера запуска.

Начиная с dbmerge 2.6.0, при недоступной аренде отдельный merge с `lease_options`
вызывает `LeaseBusy`, а не возвращает `None`. Цикл витрины обрабатывает занятость без
продвижения прогресса; перехватывать исключение внутри обработчика и выдавать его за успех не нужно.

Все примеры пишут данные через tracked merge с явной арендой прохода.
Произвольный SQL вне merge не получает автоматически SQL-fencing.
Для защищённых merge используйте явный handle, как в примерах dbmerge.
Проверки между разными движками не являются распределённой транзакционной защитой.
Раздельные аренды не создают параллельное выполнение: один worker обрабатывает
changes между блоками rebuild. Эксперимент с двумя scope-фильтрованными циклами
заменён штатным контрактом dbmerge; перед миграцией остановите старые workers.

## Пересборка и остановка

```python
from dbmerge import request_rebuild, rebuild_requested

destination = ("source", "ZakazyKlientov")
request_rebuild(engine, destination, schema="service")
pending = rebuild_requested(engine, destination, schema="service")
```

Обычный первый проход без `watermark` сохраняет безопасную отметку, но не загружает историю.
Для первоначального наполнения выполните `mart.run_once(rebuild=True)` после загрузки
источников или поставьте пересборку в очередь через `request_rebuild()`.
`run_once(rebuild=True)` не меняет очередь: если аренда занята, вернётся `False`, и вызов нужно повторить.

Состояние хранится в `dbmerge_marts`, без отдельной таблицы onecdc.
Запрос из очереди после ошибки остаётся в очереди; повторная пересборка начинается с первого блока.
Новый запрос во время пересборки не теряется. Прямое редактирование флага SQL
не заменяет API запроса. `request_stop()` останавливает все циклы dbmerge
в процессе; для нового запуска нужен `reset_stop()`. Перед закрытием tracker
дождитесь завершения workers. При сбое между коммитом данных и сохранением
watermark проход повторяется, поэтому callback должен быть идемпотентным.

### Пул подключений ClickHouse к PostgreSQL

Инкремент агрегатного примера обращается к источникам PostgreSQL из нескольких
веток запроса. Если на инкременте возникает `POSTGRESQL_CONNECTION_FAILURE`,
проверьте размер пула PostgreSQL на стороне ClickHouse. Для примеров проверена
настройка `postgresql_connection_pool_size=64`: её можно передать параметром
в `ONECDC_CLICKHOUSE_URL` (или `ONECDC_TEST_CLICKHOUSE_URL` для тестов).
При выборе размера учитывайте лимит подключений PostgreSQL и число воркеров.

## Живой тест без записи объектов в 1С

```sh
uv run --extra dev pytest -o addopts= -m integration -v -s tests/test_cdc_run_once.py -k test_live_1c_with_dbmerge_tracker
```

Тест дважды читает пакеты настроенных контуров `trade_demo1` и `buh_demo1` без
подтверждения и проверяет журнал dbmerge во временной PostgreSQL-схеме. Для `trade_demo1`
он также пересобирает обе PostgreSQL-витрины. Пустая очередь проверяет только чтение
пакета, а не сохранение изменений.

## Живой тест с созданием трафика через OData

`tests/test_live_odata_traffic.py` предназначен только для тестового контура
`trade_demo1`. Явное разрешение записи обязательно:

```sh
ONECDC_LIVE_WRITE=1 uv run pytest tests/test_live_odata_traffic.py -m integration -o addopts='' -v -s
```

Тест полностью загружает источники во временную PostgreSQL-схему, строит обе
витрины, меняет код номенклатуры и номер заказа, восстанавливает поля,
перепроводит документ, отменяет и восстанавливает проведение. После каждого
CDC-прохода сравнивает все строки витрин с результатом полного `SELECT` через `EXCEPT ALL`
в обе стороны, без создания представлений.
Повторное чтение пакета не должно запускать лишние пересчёты.

Для теста нужен проведённый заказ с активными движениями, которому конфигурация 1С
разрешает отмену проведения. Если 1С отклоняет `Unpost` для выбранного заказа,
запустите тест с `ONECDC_LIVE_EXCLUDE_ORDER` равной `Ref_Key` этого заказа:
его пропустят при выборе следующего кандидата. Код HTTP 500 сам по себе не
подтверждает, что состояние документа осталось прежним; тест проверяет его чтением.

`notify_changes=False`: пакеты не списываются. Исходные поля и состояние
проведения сохраняются в `/tmp/onecdc_traffic_*-restore.json` до записи;
восстановление выполняется в `finally`. Версии объектов, записи движений при
перепроведении и регистрации обмена не откатываются побитно. При отказе HTTP
восстановление тоже может не пройти: тест сообщает об ошибке и пути резервной
копии. Временная PostgreSQL-схема удаляется после прогона.
