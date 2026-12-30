"""Именованные аренды полной выгрузки. Право записи определяет только dbmerge."""

from contextlib import ExitStack, contextmanager
from hashlib import sha256

from dbmerge import LeaseBusy, LeaseHandle, MergeTracker
from sqlalchemy import func, select, update

from onecdc.logging_config import get_logger

logger = get_logger(__name__)


class FullLoadClaim:
    """Одна аренда на целевую схему и объект, включая его табличные части."""

    def __init__(self, tracker: MergeTracker, metadata, schema: str | None):
        self.tracker = tracker
        self.metadata = metadata
        if schema is None:
            with metadata.engine.connect() as conn:
                schema = conn.scalar(select(func.current_schema()))
        self.prefix = f'onecdc:full:{len(schema)}:{schema}:'

    def resource(self, name: str) -> str:
        key = self.prefix + 'object:' + name
        if len(key) <= 249:
            return key
        return self.prefix + 'long:' + sha256(name.encode()).hexdigest()

    def marker(self, handle: LeaseHandle) -> str:
        # Реестр нужен для диагностики и объединения причин повторных заявок.
        # Токен защищает от запоздалой очистки даже при том же owner.
        return f'{self.tracker.owner}:{handle.token}'

    def live_claims(self) -> set[str]:
        active = self.tracker.active_leases(self.prefix)
        short = self.prefix + 'object:'
        result = {key[len(short):] for key in active if key.startswith(short)}
        if len(result) != len(active):
            result.update(name for name in self.metadata if self.resource(name) in active)
        return result

    @contextmanager
    def hold(self, name: str):
        # Ловим только отказ на входе, не LeaseBusy из самой выгрузки.
        with ExitStack() as stack:
            try:
                handle = stack.enter_context(self.tracker.lease(self.resource(name)))
            except LeaseBusy:
                yield None
                return
            table = self.metadata.objects_table
            if table is None:
                yield handle
                return
            target = table.c.object_full_name == name
            marker = self.marker(handle)
            with self.metadata.engine.begin() as conn:
                found = conn.execute(update(table).where(target).values(
                    full_load_owner=marker, full_load_heartbeat_at=func.clock_timestamp())).rowcount
                handle.guard_progress(conn)
            if not found:
                logger.error('Cannot claim %s for full load: it is not in the object registry', name)
                yield None
                return
            try:
                yield handle
            finally:
                with self.metadata.engine.begin() as conn:
                    conn.execute(update(table).where(target, table.c.full_load_owner == marker)
                                 .values(full_load_owner=None, full_load_heartbeat_at=None))
