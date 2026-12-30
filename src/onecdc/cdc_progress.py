"""Состояние доставки CDC. Все переходы сериализованы строкой аренды узла."""

from dbmerge import LeaseHandle
from sqlalchemy import func, select, update

from onecdc.logging_config import get_logger

logger = get_logger(__name__)


class CDCProgress:
    def __init__(self, engine, table, key, exchange, journal):
        self.engine = engine
        self.table = table
        self.key = key
        self.exchange = exchange
        self.journal = journal

    def _read(self, conn, handle: LeaseHandle):
        # Сначала блокируем и продлеваем именно этот захват до конца транзакции.
        handle.guard_progress(conn)
        return conn.execute(select(self.table).where(
            self.table.c.queue_guid == self.key).with_for_update()).mappings().one()

    def _save(self, conn, **values):
        conn.execute(update(self.table).where(self.table.c.queue_guid == self.key).values(**values))

    def _confirmed(self, conn, number, skips):
        loss = dict(last_loss_message_no=number, last_loss_objects=skips) if skips else {}
        self._save(conn, last_confirmed_message_no=number, last_confirmed_at=func.now(),
                   pending_message_no=None, pending_since=None, parse_failures={}, pending_skips=[],
                   state='CONFIRMED', consecutive_failures=0, **loss)

    def _report_loss(self, number, skips):
        if skips:
            logger.error('CHANGES LOST: node %s confirmed message %s without all changes for %s; '
                         'fix the cause and reload affected supported objects',
                         self.key, number, ', '.join(skips))
            try:
                self.journal.record_loss(self.exchange, self.key, number, skips)
            except Exception:
                logger.exception('Cannot record confirmed CDC loss for node %s, message %s', self.key, number)

    def prepare(self, handle, number, failed, skipped, limit, *, empty=False):
        """После записи данных, до HTTP. Не оставляем транзакцию открытой на время ACK."""
        recovered = None
        with self.engine.begin() as conn:
            old = self._read(conn, handle)
            pending = old.get('pending_message_no')
            same = pending == number
            if pending is not None and number > pending and old['state'] == 'CONFIRMATION_UNKNOWN':
                # ReceivedNo уже продвинулся, хотя ответ на POST не дошёл до клиента.
                recovered = pending, old['pending_skips']
                self._confirmed(conn, *recovered)
            previous = (old.get('parse_failures') or {}) if same else {}
            counts = {name: min(limit, previous.get(name, 0) + 1) for name in failed}
            blocked = any(n < limit for n in counts.values())
            if empty:
                if same and old['state'] == 'CONFIRMATION_UNKNOWN':
                    logger.warning('No confirmation evidence for empty message %s on node %s', number, self.key)
                elif old and not recovered and old['pending_since']:
                    self._save(conn, state='IDLE', pending_since=None, pending_message_no=None,
                               consecutive_failures=0, parse_failures={}, pending_skips=[])
            else:
                attempts = (old.get('consecutive_failures') or 0) + 1 if same else 1
                self._save(conn, state='RETRYING' if blocked else 'CONFIRMATION_UNKNOWN',
                           pending_message_no=number, pending_since=old['pending_since'] if same else func.now(),
                           parse_failures=counts, pending_skips=[] if blocked else sorted(set(failed) | skipped),
                           consecutive_failures=attempts if blocked else attempts - 1,
                           **(dict(last_error_at=func.now(), last_error_type='ParseFailure') if blocked else {}))
                if blocked and attempts >= limit:
                    logger.error('CDC STALLED: node=%s message=%s attempts=%s', self.key, number, attempts)
        if recovered:
            self._report_loss(*recovered)
        return counts

    def confirmed(self, handle, number):
        with self.engine.begin() as conn:
            skips = self._read(conn, handle)['pending_skips']
            self._confirmed(conn, number, skips)
        self._report_loss(number, skips)

    def failure(self, handle, number, reason):
        """Не заменяем ошибку чтения/записи ошибкой самой диагностики."""
        try:
            with self.engine.begin() as conn:
                old = self._read(conn, handle)
                unknown = old.get('state') == 'CONFIRMATION_UNKNOWN'
                attempts = (old.get('consecutive_failures') or 0) + 1
                self._save(conn, state='CONFIRMATION_UNKNOWN' if unknown else 'BLOCKED',
                           pending_message_no=old.get('pending_message_no') or number,
                           pending_since=old.get('pending_since') or func.now(),
                           consecutive_failures=attempts, last_error_at=func.now(), last_error_type=reason)
                if attempts >= 3:
                    logger.error('CDC STALLED: node=%s message=%s attempts=%s error=%s',
                                 self.key, number, attempts, reason)
        except Exception:
            logger.exception('Cannot record CDC failure for node %s', self.key)