"""Отдельный процесс beta-витрин; python config/runner_marts.py.

Репликатор должен писать в тот же журнал PostgreSQL (та же БД, схема и имя таблицы).
В отдельном процессе создаётся свой MergeTracker, а не передаётся Python-объект репликатора.
Раннер закрывает свой tracker после остановки всех витрин.
Служебная схема журнала и бизнес-схемы источника/витрины задаются независимо.
"""

import signal
from concurrent.futures import ThreadPoolExecutor, as_completed

from sqlalchemy import create_engine

from dbmerge import MergeTracker, request_stop

from handlers import ZakazyKlientov, ZakazyKlientovGrouped
# from handlers import ZakazyKlientovClickHouse, ZakazyKlientovGroupedClickHouse

DB_URL = "postgresql+psycopg2://postgres:postgres@localhost:5432/onecdc"
POLL_INTERVAL = 60
DB_SCHEMA = None  # служебная схема; должна существовать, как и бизнес-схемы
SOURCE_SCHEMA = None


def main():
    engine = create_engine(DB_URL, pool_pre_ping=True, pool_size=5, max_overflow=0)
    try:
        with MergeTracker(engine, schema=DB_SCHEMA) as tracker:
            marts = [ZakazyKlientov(engine, tracker=tracker, schema=SOURCE_SCHEMA),
                     ZakazyKlientovGrouped(engine, tracker=tracker, schema=SOURCE_SCHEMA)]
            # ClickHouse engine создаёт приложение и dispose() после остановки workers:
            # ZakazyKlientovClickHouse(engine, clickhouse, 'onecdc_pg',
            #                          tracker=tracker, schema=SOURCE_SCHEMA)
            # ZakazyKlientovGroupedClickHouse(engine, clickhouse, 'onecdc_pg',
            #                                 tracker=tracker, schema=SOURCE_SCHEMA)
            previous_signals = {}
            try:
                for signum in (signal.SIGTERM, signal.SIGINT):
                    previous_signals[signum] = signal.signal(signum, request_stop)
                with ThreadPoolExecutor(max_workers=len(marts), thread_name_prefix='mart') as executor:
                    try:
                        futures = [executor.submit(mart.run_forever, poll_interval=POLL_INTERVAL)
                                   for mart in marts]
                        for future in as_completed(futures):
                            future.result()
                    finally:
                        # Остановить workers до ожидания executor и закрытия tracker.
                        request_stop()
            finally:
                for signum, previous in previous_signals.items():
                    signal.signal(signum, previous)
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()