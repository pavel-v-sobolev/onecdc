"""
Чтение и подтверждение изменений одного узла обмена 1С.

ChangeReader использует разбор данных из DataReader. Чтение SelectChanges и
подтверждение NotifyChangesReceived разделены: решение о подтверждении после
записи данных принимает Replicator.
"""

import re
from urllib.parse import unquote, urlsplit
from uuid import UUID

import requests

from onecdc.data_reader import (MAX_RESPONSE_BYTES, DataObject, DataReader,
                               EXCHANGE_MESSAGE_NO_FIELD, IS_DELETED_OR_EMPTY_FIELD)
from onecdc.metadata_reader import ENTITY_TYPES, MetadataReader, resolve_timeout
from onecdc.common_functions import (ODataFormatError, canonical_guid, check_queue_guid, format_bytes, parse_odata,
                                     raise_for_status, read_within_limit)
from onecdc.logging_config import get_logger
from onecdc.common_functions import tls_options

logger = get_logger(__name__)

TOMBSTONES_NS = 'http://purl.org/atompub/tombstones/1.0'


class InvalidExchangeNode(ValueError):
    """Настроенный узел отсутствует либо непригоден для чтения изменений."""


def _deleted_refs(feed: dict, message_no: int) -> tuple[dict[str, set[UUID]], int, int]:
    """Ссылки Atom Tombstones и число событий в ответе, включая пропущенные."""
    refs: dict[str, set[UUID]] = {}
    count = 0
    malformed = 0
    for tag, values in feed.items():
        if tag.split(':')[-1] != 'deleted-entry':
            continue
        ns = '@xmlns:' + tag.split(':')[0] if ':' in tag else '@xmlns'
        for item in values if isinstance(values, list) else [values]:
            count += 1
            try:
                if not isinstance(item, dict) or item.get(ns, feed.get(ns)) != TOMBSTONES_NS:
                    raise ValueError('invalid Atom namespace or element')
                ref = item.get('@ref')
                if not isinstance(ref, str):
                    raise ValueError('missing ref')
                path = unquote(urlsplit(ref).path)
                match = re.fullmatch(r"(\w+)\(guid'([0-9a-fA-F-]{36})'\)", path.rsplit('/', 1)[-1])
                if not match or match[1].partition('_')[0] not in ENTITY_TYPES:
                    raise ValueError('expected document or catalog GUID')
                key = UUID(match[2])
                if not key.int:
                    raise ValueError('empty GUID')
            except ValueError as exc:
                malformed += 1
                logger.error('Message %s: skipping malformed deleted-entry: %s', message_no, exc)
                continue
            refs.setdefault(match[1], set()).add(key)
    return refs, count, malformed

# Таймаут подтверждения пакета: (connect, read). Намеренно свой, а не общий DEFAULT_REQUEST_TIMEOUT
# — см. notify_changes_received. Эти значения меньше LEASE_ROLE_TTL, но ограничивают
# ожидание клиента и не гарантируют отмену запроса на сервере.
NOTIFY_TIMEOUT: tuple[float, float] = (30, 30)


class ChangeReader(DataReader):
    """
    Клиент очереди изменений одного узла плана обмена.

    read_changes заполняет объекты данными текущего пакета. notify_changes_received
    подтверждает его номер в 1С и удаляет соответствующие регистрации изменений.
    Вызывающий обязан завершить сохранение и проверить владение узлом до подтверждения.

    Args:
        odata_url: Корневой URL OData-публикации 1С.
        exchange_name: Имя плана обмена без префикса `ExchangePlan_`.
        queue_guid: `Ref_Key` принимающего узла плана обмена.
        metadata: Общий `MetadataReader` с описаниями объектов и ключей.
        odata_auth: Пара (пользователь, пароль); `None` — без аутентификации.
        request_timeout: HTTP-таймаут в секундах; `None` — (60, 900) для соединения и чтения.
            Для подтверждения пакета отдельно применяется (30, 30).
        max_response_bytes: Предел размера пакета изменений в байтах; `None` снимает ограничение.
        verify_ssl: Проверять сертификат 1С (True), указать путь к PEM или отключить проверку (False).
    """

    _is_cdc = True

    def __init__(self, odata_url: str, exchange_name: str, queue_guid: str,
                 metadata: MetadataReader, odata_auth: tuple[str, str] | None = None,
                 request_timeout: float | None = None,
                 max_response_bytes: int | None = MAX_RESPONSE_BYTES, *, verify_ssl: bool | str = True):
        super().__init__(odata_url, metadata, odata_auth, request_timeout,
                         max_response_bytes=max_response_bytes, verify_ssl=verify_ssl)
        self.exchange_name = exchange_name
        # Канонизируем здесь, а не только в конструкторе репликатора: ридер создают и напрямую,
        # и тогда guid из формы 1С (верхний регистр) не совпал бы с Ref_Key при сравнении.
        self.queue_guid = check_queue_guid(queue_guid)
        self.message_no = 0
        self.deletions: dict[str, DataObject] = {}

    def read_changes(self):
        """Прочитать следующий пакет в память, заменив предыдущие данные без подтверждения 1С."""
        # Узел не задан — дальше идти бессмысленно: подсказываем, из чего выбирать.
        if not self.queue_guid:
            self._raise_no_queue_guid()
        # Сбрасываем накопленные данные предыдущего цикла (важно для run_forever).
        self.clear()
        self.deletions.clear()
        self.message_no = self.get_last_received_no()+1
        self.exchange_message_no = self.message_no
        self.entries_read = 0

        logger.info(f"Reading changes from 1C (message {self.message_no})")

        url = f"{self.odata_url}/SelectChanges?DataExchangePoint='{self.odata_url}/ExchangePlan_{self.exchange_name}(guid'{self.queue_guid}')'&MessageNo={self.message_no}"

        context = f'SelectChanges (message {self.message_no})'
        # Потоково и с потолком: пакет формирует 1С, и ограничить его со стороны клиента нечем —
        # $top/$filter она здесь игнорирует. Единственное, что в нашей власти, — не принимать
        # ответ, который нас убьёт (см. read_within_limit и MAX_RESPONSE_BYTES).
        with requests.post(url, auth=self.odata_auth, stream=True, **tls_options(self.verify_ssl),
                           timeout=resolve_timeout(self.request_timeout)) as response:
            if not response.ok:
                raise_for_status(response, context)
            body = read_within_limit(response, self.max_response_bytes, context)
            encoding = response.encoding or 'utf-8'
        self.last_response_bytes = len(body)

        feed = parse_odata(body.decode(encoding, errors='replace'), 'feed', context,
                           force_list=('d:element', 'entry'))
        if feed is not None and not isinstance(feed, dict):
            raise ODataFormatError(f'{context}: unexpected Atom feed content')
        change_entries = (feed or {}).get('entry') or []

        # Сколько entry было В ответе — отдельно от того, сколько объектов удалось разобрать.
        # Различать обязательно: пакет из одних неподдерживаемых классов даёт ноль объектов, и по
        # их числу он неотличим от пустого пакета. А трактовки у этих двух случаев противоположные
        # (см. Replicator.run_once): пустой не подтверждаем, непустой — обязаны.
        refs, count, malformed = _deleted_refs(feed or {}, self.message_no)
        self.entries_read = len(change_entries) + count
        parsed = self.read_data_entries(change_entries, required_metadata=refs)
        if malformed:
            self.failed_objects['<deleted-entry>'] = f'{malformed} malformed deletions'
        if refs:
            self._read_deletions(refs)
        if count:
            logger.info('Message %s: received %s deleted-entry events', self.message_no, count)
        # Одна строка на пакет: что пришло, сколько строк и сколько весил ответ. Раньше лог писался
        # на каждую entry, и один пакет давал сотни одинаковых строк.
        logger.info("Read changes (message %s): %s entries, %s rows, %s%s",
                    self.message_no, self.entries_read, self.rows_read(),
                    format_bytes(self.last_response_bytes),
                    ''.join(f'\n    {name}: {n} entries' for name, n in parsed.items()))

    def rows_read(self) -> int:
        """Вернуть число разобранных строк, включая строки пакета физических удалений."""
        return super().rows_read() + sum(batch.data_length for batch in self.deletions.values())

    def _read_deletions(self, refs: dict[str, set[UUID]]) -> None:
        # Отдельный merge: DataObject дополняет пропущенные реквизиты до NULL, а в
        # смешанном пакете у удалённого владельца надо сохранить прежние реквизиты.
        snapshot = self._response_metadata
        accepted: dict[str, set[UUID]] = {}
        for name, keys in refs.items():
            meta = snapshot.get(name)
            if meta is None or meta.is_table_part or meta.primary_key != {'Ref_Key': 'Guid'}:
                self.failed_objects[name] = 'unknown metadata or invalid deleted-entry key'
                logger.error('Message %s: skipping %s deleted-entry for %s: unknown metadata or '
                             'invalid key', self.message_no, len(keys), name)
                continue
            conflicts = keys.intersection(self[name].data.get('Ref_Key', ())) if name in self else set()
            if conflicts:
                self.skipped_objects.add(name + ' (conflicting deletion)')
                logger.error('Message %s: skipping %s deleted-entry for %s: conflicting live entry '
                             '(example Ref_Key=%s)', self.message_no, len(conflicts), name, min(conflicts))
                keys = keys - conflicts
            if not keys:
                continue
            accepted[name] = keys
            self.deletions[name] = DataObject(meta, [
                {'Ref_Key': key, IS_DELETED_OR_EMPTY_FIELD: True,
                 EXCHANGE_MESSAGE_NO_FIELD: self.message_no} for key in keys])
        for part, meta in snapshot.items():
            if meta.is_table_part and (owner := self.metadata.owner_of(part, snapshot=snapshot)) in accepted:
                if not meta.primary_key or meta.object_key != ['Ref_Key']:
                    self.failed_objects[part] = 'invalid table part key for deletion'
                    logger.error('Message %s: skipping physical deletion in table part %s of %s '
                                 'for %s owners: invalid table part key',
                                 self.message_no, part, owner, len(accepted[owner]))
                    continue
                self.deletions[part] = DataObject(meta, [
                    self._make_empty_table_part_record(part, key, snapshot=snapshot) for key in accepted[owner]])

    def notify_changes_received(self):
        """
        Подтвердить текущий пакет запросом NotifyChangesReceived.

        Используется отдельный таймаут NOTIFY_TIMEOUT=(30, 30), чтобы сократить ожидание
        по сравнению с чтением пакета. Клиентский таймаут не отменяет уже начатую обработку
        на сервере: при обрыве результат подтверждения может быть неизвестен.
        HTTP-ошибка передаётся вызывающему; следующий цикл заново читает ReceivedNo.
        """
        url = f"{self.odata_url}/NotifyChangesReceived?DataExchangePoint='{self.odata_url}/ExchangePlan_{self.exchange_name}(guid'{self.queue_guid}')'&MessageNo={self.message_no}"
        # Ошибочный HTTP-ответ вызывает HTTPError. При следующей попытке номер пакета
        # определяется заново по ReceivedNo: сервер мог обработать запрос до обрыва ответа.
        with requests.post(url, auth=self.odata_auth, timeout=NOTIFY_TIMEOUT, stream=True,
                           **tls_options(self.verify_ssl)) as response:
            raise_for_status(response, f'NotifyChangesReceived (message {self.message_no})')
        logger.info(f"Changes confirmed for queue {self.queue_guid} (message {self.message_no})")


    def read_nodes(self) -> list[dict]:
        """Вернуть все узлы плана обмена в формате OData, включая ЭтотУзел."""
        url = f"{self.odata_url}/ExchangePlan_{self.exchange_name}?$format=json"
        with requests.get(url, auth=self.odata_auth, timeout=resolve_timeout(self.request_timeout),
                          stream=True, **tls_options(self.verify_ssl)) as response:
            raise_for_status(response, f'ExchangePlan_{self.exchange_name}')
            payload = response.json()
        nodes = payload.get('value') if isinstance(payload, dict) else None
        if not isinstance(nodes, list) or any(not isinstance(node, dict) or 'Ref_Key' not in node
                                               for node in nodes):
            raise ODataFormatError(f'ExchangePlan_{self.exchange_name}: invalid exchange node list')
        return nodes

    def available_nodes(self) -> list[dict]:
        """
        Узлы, которые можно указать в queue_guid: всё, кроме ЭтотУзел (ThisNode) — он описывает
        саму базу-источник, подписаться на его изменения нельзя.
        """
        return [node for node in self.read_nodes() if not node.get('ThisNode')]

    @staticmethod
    def _nodes_listing(nodes) -> str:
        """Сформировать список узлов для журнала, из которого можно скопировать GUID в настройки."""
        return ''.join(f"\n    {node.get('Ref_Key')}  {node.get('Code') or ''}"
                       f"  {node.get('Description') or ''}".rstrip()
                       for node in nodes if not node.get('ThisNode'))

    def _raise_no_queue_guid(self):
        """Сообщить об отсутствии queue_guid и вывести список доступных узлов плана обмена."""
        try:
            nodes = self.available_nodes()
        except Exception as error:
            # Список не получили (нет связи / неверный exchange_name) — сообщение об этом не должно
            # подменять собой главную ошибку: она всё равно ниже.
            logger.warning("Could not list nodes of exchange plan %s: %s", self.exchange_name, error)
        else:
            if nodes:
                logger.error("queue_guid is not set. Available nodes of exchange plan %s:%s",
                             self.exchange_name, self._nodes_listing(nodes))
            else:
                logger.error("queue_guid is not set, and exchange plan %s has no nodes besides "
                             "ThisNode: create a node for this replication in 1C",
                             self.exchange_name)
        raise InvalidExchangeNode(f"queue_guid is not set (exchange plan {self.exchange_name}): "
                                  "specify the Ref_Key of the exchange node")

    def _raise_bad_queue_guid(self, reason: str, nodes):
        """Сообщить о недопустимом узле и вывести список доступных узлов плана обмена."""
        logger.error("queue_guid %s %s. Available nodes of exchange plan %s:%s",
                     self.queue_guid, reason, self.exchange_name, self._nodes_listing(nodes))
        raise InvalidExchangeNode(f"queue_guid {self.queue_guid} {reason} "
                                  f"(exchange plan {self.exchange_name})")

    def get_last_received_no(self) -> int:
        """
        Вернуть ReceivedNo настроенного узла обмена.

        Следующий пакет запрашивается с номером ReceivedNo + 1. Отсутствующий узел и
        ThisNode вызывают ValueError с выводом доступных узлов. Ref_Key сравнивается
        в канонической форме GUID.
        """
        nodes = self.read_nodes()
        for node in nodes:
            if canonical_guid(node.get('Ref_Key')) != self.queue_guid:
                continue
            if node.get('ThisNode'):
                # Узел самой базы-источника. Он в списке есть всегда и раньше находился наравне
                # с остальными: номер брался, SelectChanges уходил по нему, и что ответит 1С,
                # зависело от платформы, а не от нас.
                self._raise_bad_queue_guid('is ThisNode, the source database itself; a receiving '
                                           'node is needed', nodes)
            return int(node['ReceivedNo'])
        self._raise_bad_queue_guid('is not a node of this exchange plan (check queue_guid and '
                                   'exchange_name)', nodes)
    

