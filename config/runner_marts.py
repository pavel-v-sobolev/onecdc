"""Витрины: в Docker запускается рядом с runner.py, вручную — python config/runner_marts.py.

В нужном блоке раскомментируйте импорт и одну или несколько строк списка.
Свои классы из handlers/ добавляйте так же. Можно использовать оба блока одновременно.
Пустые списки отключают витрины. Для обоих вариантов нужен журнал репликатора в PostgreSQL.
"""

import argparse
import os
import signal
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import ExitStack

from sqlalchemy import create_engine

from dbmerge import MergeTracker, request_rebuild, request_stop

# ==================== 1. POSTGRES — витрины в PostgreSQL ====================
# Подключение и схема репликатора: ONECDC_DB_URL и ONECDC_DB_SCHEMA.
# from handlers import ZakazyKlientov, ZakazyKlientovGrouped

POSTGRES_MARTS = [
    # ZakazyKlientov,
    # ZakazyKlientovGrouped,
]

# ==================== 2. CLICKHOUSE — витрины в ClickHouse ==================
# ONECDC_CLICKHOUSE_URL — полный URL базы витрин (clickhousedb://user:pass@host:8123/marts).
# ONECDC_CLICKHOUSE_SOURCE_DATABASE — только имя базы с движком PostgreSQL на том же
# сервере ClickHouse (по умолчанию onecdc_pg).
# Базу-источник создаёт администратор ClickHouse, используя именованную коллекцию onecdc_pg:
# CREATE DATABASE onecdc_pg ENGINE = PostgreSQL(onecdc_pg);
# Как создать коллекцию, см. handlers/zakazy_klientov_clickhouse.py.

# from handlers import ZakazyKlientovClickHouse, ZakazyKlientovGroupedClickHouse

CLICKHOUSE_MARTS = [
    # ZakazyKlientovClickHouse,
    # ZakazyKlientovGroupedClickHouse,
]

# ==================== Запуск выбранных витрин ================================


def main(rebuild=None):
    if rebuild:
        enabled = {cls.__name__ for cls in POSTGRES_MARTS + CLICKHOUSE_MARTS}
        if rebuild not in enabled:
            raise SystemExit(f'Витрина не включена в runner_marts.py: {rebuild}')
    count = len(POSTGRES_MARTS) + len(CLICKHOUSE_MARTS)
    if not count:
        print('runner_marts.py: витрины не выбраны')
        return

    schema = os.environ.get('ONECDC_DB_SCHEMA')
    interval = float(os.environ.get('ONECDC_POLL_INTERVAL', '60'))
    with ExitStack() as stack:
        if CLICKHOUSE_MARTS:
            clickhouse = create_engine(os.environ['ONECDC_CLICKHOUSE_URL'], pool_pre_ping=True)
            stack.callback(clickhouse.dispose)
            source = os.environ.get('ONECDC_CLICKHOUSE_SOURCE_DATABASE', 'onecdc_pg')

        engine = create_engine(os.environ['ONECDC_DB_URL'], pool_pre_ping=True,
                               pool_size=max(5, count), max_overflow=0)
        stack.callback(engine.dispose)
        tracker = stack.enter_context(MergeTracker(engine, schema=schema))
        marts = [cls(engine, tracker=tracker, schema=schema) for cls in POSTGRES_MARTS]
        if CLICKHOUSE_MARTS:
            marts.extend(cls(engine, tracker=tracker, schema=schema, clickhouse=clickhouse,
                             source_database=source) for cls in CLICKHOUSE_MARTS)

        if rebuild:
            mart = next(m for m in marts if type(m).__name__ == rebuild)
            request_rebuild(engine, mart.destination, schema=schema)
            print('В очереди пересборки:', rebuild)
            return

        for signum in (signal.SIGTERM, signal.SIGINT):
            previous = signal.signal(signum, request_stop)
            stack.callback(signal.signal, signum, previous)
        with ThreadPoolExecutor(max_workers=count, thread_name_prefix='mart') as executor:
            try:
                futures = [executor.submit(mart.run_forever, poll_interval=interval) for mart in marts]
                for future in as_completed(futures):
                    future.result()
            finally:
                # Остановить workers до ожидания executor и закрытия tracker.
                request_stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description='Обновление витрин', allow_abbrev=False)
    parser.add_argument('--rebuild', metavar='КЛАСС', help='Поставить включённую витрину в очередь пересборки и выйти')
    main(parser.parse_args().rebuild)