"""
Шаблон запуска репликатора, обработчиков витрин и полных выгрузок по расписанию.

Запуск: python runner.py. Каталог handlers/ должен находиться рядом: Python добавляет
каталог скрипта в sys.path. В Docker эти файлы монтируются в /config.

После настройки окружения шаблон запускает репликацию изменений. Чтобы подключить
примеры обработчиков и расписаний, раскомментируйте импорты и элементы HANDLERS и CRON_JOBS.
Число рабочих потоков и предел основного пула соединений рассчитываются по этим спискам.
Контракт витрин dbmerge и общий журнал описаны в MARTS.md; расписания — в README_API.md.

Параметры Replicator берутся из окружения и передаются явно. При необходимости значение
можно задать прямо в конструкторе, например odata_auth=None для публикации без авторизации.

Каждый MartHandler работает в своём потоке. Порядок обработчиков не определён: если одна
витрина зависит от другой, приложение должно само согласовать их обновление. Репликатор
передаёт сигналы через общий журнал dbmerge_tracking, поэтому обработчики можно запускать
и в отдельных процессах.

Для второго узла обмена создайте ещё один Replicator: добавьте его цикл в RUNNABLES,
включите его в stop_all() и завершите через close(); пересчитайте предел пула.
Для запуска только полных выгрузок оставьте Replicator исполнителем FullLoadCron,
уберите exchange_name и queue_guid из конструктора и не добавляйте CDC-цикл в RUNNABLES.

ONECDC_MODE этот файл НЕ читает: состав и режим работы задаются кодом runner.py.
Переменная действует на стандартную команду onecdc, которую образ запускает без runner.py.
"""

import logging
import os
from concurrent.futures import ThreadPoolExecutor, as_completed
from functools import partial
# Нужен расписаниям (FullLoadCron ниже), когда грузится не весь объект, а свежий хвост.
# from datetime import timedelta

from sqlalchemy import create_engine

from onecdc import FullLoadCron, Replicator
from dbmerge import MergeTracker, request_stop
import signal

# from handlers import ZakazyKlientov, ZakazyKlientovGrouped
# from handlers import ZakazyKlientovClickHouse, ZakazyKlientovGroupedClickHouse

# --- Что считаем и что выгружаем по расписанию ---------------------------------------------------

# Витрины в ClickHouse: ClickHouse сам читает загруженные таблицы из основной БД (PostgreSQL) и пишет
# результат к себе. Подключение к нему обработчик получает в конструкторе, а адрес с паролем — только
# отсюда, из окружения: в handlers/ их нет, и тесты подставляют туда своё подключение. Драйвер —
# clickhouse-connect (pip install onecdc[clickhouse]); база витрин — в пути адреса.
# create_engine ничего не открывает: ошибка в адресе проявится при первом прогоне обработчика.
# Пул общий для всех витрин ClickHouse; каждая держит одно соединение на время своего merge.
# CLICKHOUSE = create_engine(os.environ["ONECDC_CLICKHOUSE_URL"], pool_pre_ping=True)
# База ClickHouse с движком PostgreSQL, через которую он читает схему репликатора. Её один раз создаёт
# администратор ClickHouse, пароль PostgreSQL хранится там же (см. handlers/zakazy_klientov_clickhouse.py).
# CLICKHOUSE_SOURCE = "onecdc_pg"

# Обработчики витрин: пример, замените на свои. Считают витрины из уже загруженных таблиц, каждый
# своим циклом. Классы — в handlers/ рядом.
HANDLERS = [
    # partial(ZakazyKlientov),
    # partial(ZakazyKlientovGrouped),
    # partial(ZakazyKlientovClickHouse, clickhouse=CLICKHOUSE, source_database=CLICKHOUSE_SOURCE),
    # partial(ZakazyKlientovGroupedClickHouse, clickhouse=CLICKHOUSE, source_database=CLICKHOUSE_SOURCE),
]

# Полные выгрузки по расписанию: пример, замените на свои.
#
# Полная выгрузка повторно читает данные из 1С и возвращает число изменённых строк.
# Если источник не менялся, CDC уже сохранил все записи и удалений не было, ожидается ноль.
# Ненулевой результат может означать отставание CDC или физическое удаление; сам по себе он
# не доказывает потерю изменений. Выгрузка за последние дни помогает регулярно сверять данные.
#
# Имена — те, что видны в БД (латиница), как и у обработчиков: настраивая выгрузку, смотрят в базу
# и в реестр onecdc_metadata_objects (колонки object_full_name_en / fields_en). Оригинальные имена
# 1С ("Document_ЗаказКлиента") тоже принимаются. Расписание — обычная crontab-строка, время
# локальное: в контейнере задавайте TZ.
#
# Граница timedelta считается в момент срабатывания, поэтому окно едет вместе с процессом. Фильтр
# по периоду заодно делает выгрузку устойчивее: документы листаются через $skip, и выборка за пару
# прошедших суток, в отличие от всего объекта, почти не меняется под ногами.
CRON_JOBS = [
    # Каждую ночь в 03:00 — хвост за трое суток по документу, где важна свежесть.
    # dict(table_name="Document_ZakazKlienta", cron="0 3 * * *",
    #      date_field="Date", date_from=timedelta(days=3)),
    #
    # По воскресеньям в 02:00 — справочник целиком: он маленький, границы не нужны.
    # dict(table_name="Catalog_Nomenklatura", cron="0 2 * * 0"),
]

# --- Параметры -----------------------------------------------------------------------------------

# Основные переменные совпадают с настройками команды onecdc; различия — в README_ENV.md.
FULL_LOAD_WORKERS = int(os.environ.get("ONECDC_FULL_LOAD_WORKERS", "2"))
POLL_INTERVAL = float(os.environ.get("ONECDC_POLL_INTERVAL", "60"))
LOG_LEVEL = os.environ.get("ONECDC_LOG_LEVEL", "INFO").strip().upper() or "INFO"
# Сколько суток держать журнал загрузок (строка на объект на пакет — это миллионы строк в год).
# 0 — хранить всё, уборка тогда ваша.
LOG_RETENTION_DAYS = int(os.environ.get("ONECDC_LOG_RETENTION_DAYS", "30"))
# Объект, впервые пришедший в пакете изменений, репликатор сам ставит на полную выгрузку — иначе в
# БД попадёт только то, что менялось после подключения. Выключают, если первую загрузку вы
# инициируете сами: регистрацией всех изменений на стороне 1С (обработка onecdc.epf) или
# расписанием FullLoadCron. Помеченный объект фоновые потоки выгрузят в любом случае.
AUTOMATIC_FULL_LOAD = os.environ.get("ONECDC_AUTOMATIC_FULL_LOAD", "true").strip().lower() \
    not in ("0", "false", "no", "off")

# Начальный запас для цикла изменений и его служебных запросов.
REPLICATOR_CONNECTIONS = 3

# Верхний предел основного пула: три соединения плюс по одному на каждый параллельный
# поток полной выгрузки, обработчик и расписание. Это ориентир; пользовательский обработчик
# может потребовать несколько соединений. Подробнее — README_DB.md.
#
# pool_size задаёт число сохраняемых соединений, max_overflow — дополнительный предел
# при нагрузке. Пул общий: конкретные соединения не закреплены за ролью потока.
# pool_pre_ping проверяет соединение перед выдачей. Отметки живости используют отдельный пул.
engine = create_engine(
    os.environ["ONECDC_DB_URL"],
    pool_size=REPLICATOR_CONNECTIONS,
    max_overflow=FULL_LOAD_WORKERS + len(HANDLERS) + len(CRON_JOBS),
    pool_pre_ping=True,
)

DB_SCHEMA = os.environ.get("ONECDC_DB_SCHEMA")
# Схема таблиц ключей полной выгрузки; по умолчанию используется схема данных.
# Эти UNLOGGED-таблицы общие для соединений пула. Временные таблицы самого dbmerge
# создаются в сессионной схеме PostgreSQL и от DB_TEMP_SCHEMA не зависят.
DB_TEMP_SCHEMA = os.environ.get("ONECDC_DB_TEMP_SCHEMA")

# Пользователь не задан — работаем без авторизации, как и образ без runner.py. Требовать здесь обе
# переменные значило бы, что одна и та же 1С без авторизации доступна из одной раскладки образа и
# недоступна из другой.
ODATA_USER = os.environ.get("ONECDC_ODATA_USER")

tracker = MergeTracker(engine, schema=DB_SCHEMA)
marts = [factory(engine, tracker=tracker, schema=DB_SCHEMA) for factory in HANDLERS]

replicator = Replicator(
    odata_url=os.environ["ONECDC_ODATA_URL"],
    odata_auth=((ODATA_USER, os.environ.get("ONECDC_ODATA_PASSWORD", "")) if ODATA_USER else None),
    exchange_name=os.environ["ONECDC_EXCHANGE_NAME"],
    # Не знаете GUID узла — оставьте пустым: в лог выведется список узлов плана обмена.
    queue_guid=os.environ.get("ONECDC_QUEUE_GUID", ""),
    engine=engine,
    db_schema=DB_SCHEMA,
    tracker=tracker,
    db_temp_schema=DB_TEMP_SCHEMA,
    full_load_workers=FULL_LOAD_WORKERS,
    automatic_full_load=AUTOMATIC_FULL_LOAD,
    log_retention_days=LOG_RETENTION_DAYS,
)

# Уровень — после конструктора: он вешает обработчик на логгер onecdc (по умолчанию INFO), а тут
# уровень переопределяется на заданный.
logging.getLogger("onecdc").setLevel(LOG_LEVEL)

# --- Запуск ---------------------------------------------------------------------------------------

# По потоку на каждый run_forever. Считаем от списка, а не помним число: единственный поток,
# занятый репликатором навсегда, оставил бы задания обработчиков в очереди пула — витрины не
# обновлялись бы, и ни одной ошибки при этом не появилось бы.
RUNNABLES = [partial(replicator.run_forever, interval=POLL_INTERVAL)]
RUNNABLES += [partial(mart.run_forever, poll_interval=POLL_INTERVAL) for mart in marts]
cron_jobs = [FullLoadCron(replicator, **job) for job in CRON_JOBS]
RUNNABLES += [job.run_forever for job in cron_jobs]

def stop_all(signum=None, frame=None):
    request_stop()
    replicator.request_stop()
    for job in cron_jobs:
        job.request_stop()


signal.signal(signal.SIGTERM, stop_all)
signal.signal(signal.SIGINT, stop_all)
try:
    with ThreadPoolExecutor(max_workers=len(RUNNABLES), thread_name_prefix='cdc') as pool:
        try:
            tasks = [pool.submit(run) for run in RUNNABLES]
            for task in as_completed(tasks):
                task.result()
        finally:
            stop_all()
finally:
    replicator.close()
    tracker.close()
    engine.dispose()
    if 'CLICKHOUSE' in globals():
        CLICKHOUSE.dispose()
