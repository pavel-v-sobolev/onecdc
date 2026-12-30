"""
Межпроцессная исключительность: узел обмена читает только один процесс.

Почему это не решалось транзакцией. Транзакция даёт атомарность и изоляцию от частичного
состояния, но НЕ даёт взаимного исключения: классическая потеря обновления помещается внутрь неё
целиком. Поэтому захват — один `UPDATE` с предикатом, а не `SELECT` с последующей записью;
арбитраж делает сама СУБД (см. lease).

Почему проигравший не ждёт освобождения. Процессы симметричны, роли ведущего нет: на каждой
итерации идёт честная гонка, и кто победит в следующий раз, заранее не определено. Не захвативший
пропускает итерацию и пробует снова — поднятый рядом второй контейнер благодаря этому безвреден.
"""

import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from dbmerge import Lease, LeaseLost, MergeTracker
from sqlalchemy import select, text

import fake_1c
from conftest import TEST_DB_URL, TEST_QUEUE_GUID
from onecdc import Replicator
from onecdc.replicator import LEASE_HEARTBEAT_PERIOD, LEASE_ROLE_TTL


def _lease(db, owner: str) -> Lease:
    tracker = MergeTracker(db.engine, schema=db.schema)
    try:
        lease = Lease(db.engine, tracker.table, owner, ttl=LEASE_ROLE_TTL,
                      period=LEASE_HEARTBEAT_PERIOD)
        lease.ensure('node')
        return lease
    finally:
        tracker.close()


# --- Сам механизм аренды ---

def test_only_one_of_many_wins(db):
    # Восемь потоков одновременно — победитель обязан быть ровно один. Это то свойство, ради
    # которого захват сделан одним UPDATE: SELECT с последующей записью, даже в одной транзакции,
    # пропускает нескольких.
    leases = [_lease(db, f'p{i}') for i in range(8)]
    barrier = threading.Barrier(len(leases))
    winners = []

    def run(lease):
        barrier.wait()
        if lease.acquire('node'):
            winners.append(lease.owner)

    threads = [threading.Thread(target=run, args=(lease,)) for lease in leases]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    for lease in leases:
        lease.close()

    assert len(winners) == 1, f'предмет достался нескольким: {winners}'


def test_old_token_cannot_commit_after_reacquisition(db):
    with Replicator('http://fake/odata', None, engine=db.engine, db_schema=db.schema,
                    exchange_name='Test', queue_guid=TEST_QUEUE_GUID) as rep:
        assert rep._claim_node()
        first = rep._node_handle
        rep._progress.prepare(first, 17, {}, {'bad'}, 3)
        rep._release_node()
        assert rep._claim_node() and rep._node_handle.token != first.token
        with pytest.raises(LeaseLost):
            rep._progress.confirmed(first, 17)
        with db.engine.connect() as conn:
            row = conn.execute(select(rep._progress.table)).one()
        assert row.state == 'CONFIRMATION_UNKNOWN' and row.pending_skips == ['bad']


def test_expired_node_cannot_be_renewed_before_ack(db):
    lease = _lease(db, 'stale')
    try:
        assert lease.acquire('node')
        with db.engine.begin() as conn:
            conn.execute(lease.table.update().values(
                **{'heartbeat_at': text("now() - interval '1 day'")}))
        lease.heartbeat()
        assert not lease.still_mine('node')
        assert not lease.renew('node')
    finally:
        lease.close()


def test_a_dead_holder_releases_the_subject(db):
    first, second = _lease(db, 'first'), _lease(db, 'second')
    try:
        assert first.acquire('node')
        assert not second.acquire('node'), 'живого владельца перебивать нельзя'

        # Имитируем аварию без release: последняя отметка старше TTL.
        with db.engine.begin() as conn:
            conn.execute(first.table.update().values(
                **{'heartbeat_at': text(
                    f"now() - interval '{LEASE_ROLE_TTL + 60} seconds'")}))

        assert second.acquire('node'), 'брошенный предмет должен достаться следующему'
    finally:
        first.close()
        second.close()


def test_a_graceful_release_does_not_make_the_next_one_wait(db):
    first, second = _lease(db, 'first'), _lease(db, 'second')
    try:
        assert first.acquire('node')
        first.release('node')

        assert second.acquire('node'), 'после штатного ухода ждать TTL незачем'
    finally:
        first.close()
        second.close()


def test_still_mine_tells_a_takeover_apart(db):
    mine, other = _lease(db, 'mine'), _lease(db, 'other')
    try:
        assert mine.acquire('node')
        assert mine.still_mine('node')

        with db.engine.begin() as conn:
            conn.execute(mine.table.update().values(**{'owner': 'other'}))

        assert not mine.still_mine('node'), \
            'перехват обязан быть виден до необратимого действия, а не после'
    finally:
        mine.close()
        other.close()


# --- Узел обмена ---

def test_the_second_replicator_does_not_read_the_same_node(db):
    with fake_1c.running_server(Path(__file__).parent / "responses" / "trade_demo_8.5") as (
            url, fake):
        def make():
            return Replicator(odata_url=url, odata_auth=None, exchange_name="ДляODATA",
                              queue_guid=fake.queue_guid, engine=db.engine, db_schema=db.schema)

        first, second = make(), make()
        # Первый держит узел, пока идёт его цикл; второй в это время обязан пропустить свой.
        assert first._claim_node()
        try:
            assert not second._claim_node()
        finally:
            first._release_node()

        # Цикл первого закончился — узел свободен, и следующий цикл берёт тот, кто успел.
        assert second._claim_node()
        second.close()
        first.close()


def test_the_second_replicator_survives_the_cycle_it_skipped(db):
    """
    Пропущенный цикл не должен ронять процесс целиком.

    Второй репликатор до чтения метаданных не доходит — узел занят, run_once выходит раньше, —
    поэтому реестра объектов у него нет. А очередь полных выгрузок run_forever опрашивает в том же
    витке, сразу после run_once, и приходила к objects_table=None. Цикл падал, уходил в
    нарастающий backoff (120 → 240 → 480 → 960 с) и переставал даже пытаться взять узел.
    """
    with fake_1c.running_server(Path(__file__).parent / "responses" / "trade_demo_8.5") as (
            url, fake):
        def make():
            return Replicator(odata_url=url, odata_auth=None, exchange_name="ДляODATA",
                              queue_guid=fake.queue_guid, engine=db.engine, db_schema=db.schema)

        first, second = make(), make()
        first._keep_node_lease = True          # так его держит run_forever
        assert first._claim_node()
        try:
            # Ровно то, что делает виток _replication_loop, и ровно в том же порядке.
            second.run_once()
            assert second.metadata.objects_table is None, 'цикл пропущен, метаданные не читались'

            with ThreadPoolExecutor(max_workers=1) as executor:
                second._dispatch_full_loads(executor)
        finally:
            first.close()
            second.close()


def test_a_package_is_not_confirmed_after_a_takeover(db, monkeypatch):
    """
    Подтверждение необратимо: 1С удаляет по нему регистрации изменений, и вернуть их нечем.
    Поэтому перед ним аренда проверяется — процесс, которого сочли мёртвым, пока он считал пакет,
    подтверждать не вправе.
    """
    with fake_1c.running_server(Path(__file__).parent / "responses" / "trade_demo_8.5") as (
            url, fake):
        repl = Replicator(odata_url=url, odata_auth=None, exchange_name="ДляODATA",
                          queue_guid=fake.queue_guid, engine=db.engine, db_schema=db.schema)
        # После проверки чтения и записи данных захват сменился, даже при том же owner.
        save = repl._save_changes
        t = repl.tracker.table

        def takeover():
            save()
            with db.engine.begin() as conn:
                conn.execute(t.update().where(t.c.table_name == Lease.key(repl._node_resource))
                             .values(scope='new-token'))

        monkeypatch.setattr(repl, '_save_changes', takeover)
        with repl:
            repl.run_once()
            assert fake.received_no == 0, 'пакет подтверждён процессом, потерявшим узел'
            with db.engine.connect() as conn:
                assert conn.execute(select(repl._progress.table.c.state)).scalar_one() is None
                assert conn.scalar(select(t.c.owner).where(t.c.scope == 'new-token')) == repl.tracker.owner


def test_a_package_is_confirmed_while_the_node_is_ours(db):
    with fake_1c.running_server(Path(__file__).parent / "responses" / "trade_demo_8.5") as (
            url, fake):
        repl = Replicator(odata_url=url, odata_auth=None, exchange_name="ДляODATA",
                          queue_guid=fake.queue_guid, engine=db.engine, db_schema=db.schema)

        repl.run_once()

        assert fake.received_no == 1


@pytest.mark.parametrize("level", ["REPEATABLE_READ", "SERIALIZABLE"])
def test_a_stricter_isolation_level_does_not_break_the_claim(db, level):
    """
    На уровнях выше READ COMMITTED проигравший в гонке получает не rowcount=0, а ошибку
    сериализации. Уровень задаёт пользователь, создавая engine, поэтому такая ошибка обязана
    читаться как проигрыш, а не как авария.
    """
    from sqlalchemy import create_engine

    engine = create_engine(TEST_DB_URL, isolation_level=level)
    leases = [Replicator('http://fake/odata', None, engine=engine, db_schema=db.schema,
                         exchange_name='Test', queue_guid=TEST_QUEUE_GUID) for _ in range(4)]
    barrier = threading.Barrier(len(leases))
    winners, errors = [], []

    def run(lease):
        barrier.wait()
        try:
            if lease._claim_node():
                winners.append(lease.tracker.owner)
        except Exception as exc:      # noqa: BLE001 — ровно это и проверяем
            errors.append(type(exc).__name__)

    threads = [threading.Thread(target=run, args=(lease,)) for lease in leases]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    for lease in leases:
        lease.close()
    with Replicator('http://fake/odata/standard.odata', None, engine=engine, db_schema=db.schema,
                    exchange_name='Test', queue_guid=TEST_QUEUE_GUID) as next_reader:
        assert next_reader._claim_node()
        with engine.connect() as conn:
            assert conn.get_isolation_level() == level.replace('_', ' ')
    engine.dispose()

    assert len(winners) == 1
    assert errors == [], 'сбой сериализации должен читаться как проигрыш, а не падать'


# --- CDC-08: истечение отметки живости доказывает молчание, а не смерть ---

def test_the_role_ttl_is_long_enough_to_need_real_silence(db):
    # Аренда роли уходит по молчанию. При 90 секундах хватает четырёх несостоявшихся продлений
    # подряд, при 900 — нужно сорок пять. Молчать четыре такта и работать дальше — бывает;
    # молчать сорок пять — почти противоречие.
    from dbmerge.tracking import HEARTBEAT_TTL as CLAIM_HEARTBEAT_TTL

    assert LEASE_ROLE_TTL / LEASE_HEARTBEAT_PERIOD >= 30
    # А у объекта под выгрузкой срок остаётся коротким: это единица работы, а не роль, и упавшая
    # выгрузка должна освобождать объект быстро, иначе он застрянет в очереди без причины.
    assert CLAIM_HEARTBEAT_TTL < LEASE_ROLE_TTL


def test_confirming_a_package_cannot_outlive_the_lease():
    # Общий таймаут рассчитан на чтение пакета (15 минут на ответ, пакет 1С формирует долго).
    # Для подтверждения это опасно: запрос, провисевший дольше аренды, применится уже тогда,
    # когда узлом владеет другой — причём без всякого замирания, просто от медленного ответа.
    from onecdc.change_reader import NOTIFY_TIMEOUT
    from onecdc.metadata_reader import DEFAULT_REQUEST_TIMEOUT

    assert max(NOTIFY_TIMEOUT) < LEASE_ROLE_TTL, 'подтверждение может пережить аренду'
    assert max(NOTIFY_TIMEOUT) < max(DEFAULT_REQUEST_TIMEOUT), 'таймаут подтверждения не сужен'


def test_the_node_lease_is_held_across_cycles_inside_the_loop(db):
    # внутри run_forever аренда живёт через все циклы: отпускать её каждую минуту значило бы
    # устраивать новую гонку на ровном месте, а читатель мигал бы между процессами.
    with fake_1c.running_server(Path(__file__).parent / "responses" / "trade_demo_8.5") as (
            url, fake):
        first = Replicator(odata_url=url, odata_auth=None, exchange_name="ДляODATA",
                           queue_guid=fake.queue_guid, engine=db.engine, db_schema=db.schema)
        second = Replicator(odata_url=url, odata_auth=None, exchange_name="ДляODATA",
                            queue_guid=fake.queue_guid, engine=db.engine, db_schema=db.schema)
        try:
            first._keep_node_lease = True       # так его выставляет run_forever
            first.run_once()
            token = first._node_handle.token
            first.run_once()
            assert first._node_handle.token == token

            assert first._node_lease.still_mine(first._node_resource), 'узел отпущен между циклами'
            assert not second._claim_node(), 'сосед перехватил узел между циклами'

            first.close()
            assert second._claim_node(), 'после штатной остановки ждать TTL незачем'
        finally:
            second.close()


def test_a_lost_lease_after_confirming_is_reported(db, monkeypatch, caplog):
    # Предотвратить уже поздно, но потеря перестаёт быть молчаливой. Автоматически при этом
    # ничего не перевыгружаем: потеря аренды НЕ означает потери данных — перехвативший почти
    # наверняка сохранил всё сам, и часы работы 1С по такому подозрению несоразмерны.
    import logging

    with fake_1c.running_server(Path(__file__).parent / "responses" / "trade_demo_8.5") as (
            url, fake):
        repl = Replicator(odata_url=url, odata_auth=None, exchange_name="ДляODATA",
                          queue_guid=fake.queue_guid, engine=db.engine, db_schema=db.schema)
        try:
            # Перехват после успешного HTTP, до записи прогресса.
            notify = repl.changes.notify_changes_received

            def takeover():
                notify()
                t = repl.tracker.table
                with db.engine.begin() as conn:
                    conn.execute(t.update().where(t.c.table_name == Lease.key(repl._node_resource))
                                 .values(owner='other'))

            monkeypatch.setattr(repl.changes, 'notify_changes_received', takeover)
            with caplog.at_level(logging.ERROR):
                repl.run_once()

            assert fake.received_no == 1, 'подтверждение всё же прошло — иначе нечего обнаруживать'
            errors = [r.message for r in caplog.records
                      if r.levelno >= logging.ERROR and 'taken over' in r.message]
            assert errors, 'перехват во время подтверждения остался незамеченным'
        finally:
            repl.close()


def test_a_standalone_run_once_releases_the_node(db):
    """
    Одиночный run_once — самостоятельный режим (в том числе по расписанию снаружи), и процесс
    после него завершается. Оставь он узел захваченным, следующий запуск через минуту молча
    ничего бы не сделал, и так все 15 минут TTL.
    """
    with fake_1c.running_server(Path(__file__).parent / "responses" / "trade_demo_8.5") as (
            url, fake):
        def make():
            return Replicator(odata_url=url, odata_auth=None, exchange_name="ДляODATA",
                              queue_guid=fake.queue_guid, engine=db.engine, db_schema=db.schema)

        first = make()
        first.run_once()

        # Другой процесс (следующий запуск по расписанию) обязан взять узел сразу.
        second = make()
        try:
            assert second._claim_node(), 'узел остался захваченным завершившимся процессом'
        finally:
            second.close()
