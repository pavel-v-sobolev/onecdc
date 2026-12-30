"""
Метаданные OData и реестр объектов OneCDC в целевой БД.

MetadataReader читает описания объектов, полей и ключей; NameMapper закрепляет
за ними имена БД. В onecdc_metadata_objects сохраняются описание и состояние
полной выгрузки. MetadataObject представляет один объект и классификацию полей
регистра. Чтение 1С выполняется при запросе метаданных, а не в конструкторе.
"""

import requests
import threading
from typing import Any
from collections import UserDict
from collections.abc import Iterable
from contextlib import nullcontext
from datetime import datetime

from sqlalchemy import (String, Uuid, BigInteger, Integer, SmallInteger, Numeric, Boolean, DateTime,
                        Float, JSON, Column, Engine, MetaData, Table, bindparam, case, func, inspect, select, update)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import NoSuchTableError
from dbmerge import dbmerge

from onecdc.name_mapper import SCOPE_OBJECT, NameMapper, field_scope
from onecdc.db_logs import LOAD_TYPE_CHANGES, REPLICATOR_LOG, align_timestamp_columns
from onecdc.common_functions import (check_verify_ssl, format_bytes, odata_auth_header, tls_options,
                                     MAX_RESPONSE_BYTES, ODataFormatError, parse_odata, read_within_limit,
                                     parse_object_full_name, raise_for_status)
from onecdc.logging_config import get_logger, load_mode, LOAD_MODE_METADATA

logger = get_logger(__name__)


class FullLoadRequestError(RuntimeError):
    """Не удалось поставить объект в очередь полной выгрузки.

    Args:
        message: Причина отказа.
    """

    def __init__(self, message: str):
        super().__init__(message)

# Таймауты HTTP-запросов к 1С по умолчанию: (connect, read) в секундах. requests с timeout=None
# висит бесконечно при недоступном сервере.
# connect ограничивает установку соединения, read — ожидание данных между чтениями.
# Ни одно из значений не задаёт предел длительности всего HTTP-запроса.
# Read — 15 минут: пакет изменений или страница полной выгрузки бывает реально большой,
# и 1С формирует его долго; таймаут должен ловить зависший сервер, а не медленный ответ.
# С периодом опроса это не связано: цикл опроса может быть заметно короче обработки пакета.
# Применяется, когда request_timeout не задан явно (None).
DEFAULT_REQUEST_TIMEOUT: tuple[float, float] = (60, 900)


def resolve_timeout(request_timeout: float | tuple[float, float] | None):
    """Вернуть заданный таймаут или DEFAULT_REQUEST_TIMEOUT, если передано None."""
    return DEFAULT_REQUEST_TIMEOUT if request_timeout is None else request_timeout


# Таблица-реестр объектов 1С и состояния их полной выгрузки (см. MetadataReader).
METADATA_OBJECTS_TABLE = 'onecdc_metadata_objects'


def request_full_load(engine: Engine, names: Iterable[str] | None = None, *,
                      schema: str | None = None, reason: str = 'Manual request') -> list[str]:
    """Заказать выгрузку без обращения к 1С. None — виденные в CDC объекты схемы, [] — ни одного."""
    requested = None if names is None else ({names} if isinstance(names, str) else set(names))
    if requested is not None and not requested:
        return []
    try:
        table = Table(METADATA_OBJECTS_TABLE, MetaData(), schema=schema, autoload_with=engine)
    except NoSuchTableError:
        raise FullLoadRequestError('Нет реестра объектов. Сначала запустите репликацию.') from None
    c = table.c
    if requested is None and 'received_via_cdc' not in c:
        raise FullLoadRequestError('Для массовой выгрузки сначала обновите метаданные репликатора.')
    target = c.received_via_cdc.is_(True) if requested is None else c.object_full_name.in_(requested)
    with engine.begin() as conn:
        rows = conn.execute(select(c.object_full_name, c.full_load_is_required, c.full_load_request_reason,
                                   c.full_load_owner).where(target, c.absent_from_metadata.is_not(True))
                            .order_by(c.object_full_name).with_for_update()).all()
        queued = [r.object_full_name for r in rows]
        if requested and (missing := requested.difference(queued)):
            raise FullLoadRequestError('Заявки не поставлены. Нет в реестре или публикации 1С: '
                                       + ', '.join(sorted(missing)))
        if rows:
            conn.execute(update(table).where(c.object_full_name == bindparam('target_name')).values(
                full_load_is_required=True, full_load_requested_at=func.clock_timestamp(),
                full_load_request_reason=bindparam('new_reason')),
                [{'target_name': row.object_full_name, 'new_reason': _request_reason(row, reason)}
                 for row in rows])
    logger.info('Full load requested for %d objects: %s', len(queued), ', '.join(queued))
    return queued


def _request_reason(row, reason):
    previous = row.full_load_request_reason
    if not row.full_load_is_required or not previous:
        return reason
    if row.full_load_owner or reason not in previous.split('\n'):
        return f'{previous}\n{reason}'
    return previous

# dbmerge добавляет колонки, но не меняет тип существующих. merged_on отдельно
# обрабатывает align_merge_timestamps с учётом зависимых представлений.
_FULL_LOAD_TIMESTAMPS = {
    'full_load_requested_at': DateTime(timezone=True),
    'last_full_load_dt': DateTime(timezone=True),
    'full_load_heartbeat_at': DateTime(timezone=True),
}

type_mapping = {'Guid':Uuid(),
                'Int64':BigInteger(),
                # Int32 приходит там, где у объекта числовой код/номер (Code, Number) и у номеров
                # сообщений плана обмена (ReceivedNo/SentNo) — см. Приложение 12 руководства
                # разработчика. Без него поле отбрасывалось бы как «неизвестный тип».
                'Int32':Integer(),
                'Int16':SmallInteger(),
                'String':String(),
                'Double':Numeric(),
                'Boolean':Boolean(),
                'DateTime':DateTime(),
                # ХранилищеЗначения публикуется парой полей: <Имя> (Edm.Stream, см. IGNORED_TYPES)
                # и <Имя>_Base64Data (Edm.Binary). Binary реально приходит в теле ответа
                # base64-строкой (в ней бывает JSON или XML-сериализация 1С), поэтому храним как текст.
                'Binary':String()}

# Типы, которых нет в данных: их нельзя отобразить в колонку, но это не ошибка метаданных.
# Collection — табличная часть, читается отдельным объектом.
# Stream — media-link (ХранилищеЗначения): в m:properties не приходит никогда,
# значение доступно только отдельным GET по ссылке.
IGNORED_TYPES = ('Collection', 'Stream')

GUESS_UUID_TYPES = True

# Постфикс соседней колонки составного типа: в ней лежит ссылка, приведённая к uuid, — тем и
# полезна, что по ней джойнятся ключи других таблиц. Само поле остаётся текстовым и хранит
# значение как есть (см. DataReader._get_record_fields).
COMPOSITE_GUID_SUFFIX = '_Guid'
# При GUESS_UUID_TYPES=True строковое поле Recorder трактуется как ссылка.
# Для прочих составных полей само значение остаётся текстом; ссылка при наличии
# дополнительно записывается в <поле>_Guid. См. _composite_reference_fields в data_reader.

# Регистр бухгалтерии в OData устроен ровно как регистраторный регистр накопления: EntityType с
# ключом Recorder(+Recorder_Type) и коллекцией RecordSet, рядом <Имя>_RecordType с описанием полей
# движения. Поэтому он разбирается тем же кодом; отличается только классификация полей
# (см. _classify_register_fields) и то, что субконто в набор записей вообще не приходят.
# Регистр расчёта сюда не входит: у него своя структура записи (периоды действия, вытеснение).
REGISTER_TYPES = ('InformationRegister','AccumulationRegister','AccountingRegister')
# Ссылочные классы: устроены одинаково (Ref + DeletionMark + реквизиты + табличные части),
# поэтому разбираются общим кодом. Регистры сюда не входят — см. REGISTER_TYPES
# (Приложение 12 руководства разработчика, разделы 12.11 и 12.12).
ENTITY_TYPES = ('Catalog','Document')
# Планы видов характеристик, планы счетов, планы видов расчёта, бизнес-процессы и задачи здесь
# сознательно отсутствуют. Устроены они так же, и общий код их разобрал бы, но ни одного живого
# ответа 1С этих классов мы не видели: в тестах их метаданные собраны руками из трёх полей, в
# записанных ответах их нет, демо-база в OData их не публикует. Обещать поддержку, которую нечем
# подтвердить, дороже, чем её не обещать: объект такого класса в плане обмена будет громко
# пропущен (CHANGES LOST), а не тихо сохранён неизвестно как.
#
# Класс возвращается сюда вместе с записанными ответами 1С и тестом на них, не раньше.

# Классы, которые мы умеем сохранять. Всё остальное, придя в пакете изменений, будет потеряно
# (пакет подтверждается целиком), поэтому такие объекты логируются отдельно — см. read_data_entries.
SUPPORTED_TYPES = REGISTER_TYPES + ENTITY_TYPES
METADATA_POSTFIXES = ('_RecordType','_RowType','_Balance','_Turnover','_BalanceAndTurnover')
ODATA_PREFIX = 'StandardODATA.'
TYPE_PREFIX = 'Edm.'

# Поля регистратора в OData: Recorder (+Recorder_Type), если регистратором может быть несколько
# типов документов, и Recorder_Key (Guid, без Recorder_Type), если тип регистратора единственный.
RECORDER_FIELDS = ('Recorder', 'Recorder_Key', 'Recorder_Type')

ACCOUNTING_REGISTER_TYPE = 'AccountingRegister'
# Системные поля движений регистра (не измерения/ресурсы/реквизиты).
SYSTEM_REGISTER_FIELDS = frozenset(
    ('Period', 'LineNumber', 'Active', 'RecordType') + RECORDER_FIELDS)
# Поля period-спайна в виртуальной таблице _Turnover (агрегаты по периодам, не измерения).
TURNOVER_PERIOD_FIELDS = frozenset(
    ('Period', 'SecondPeriod', 'MinutePeriod', 'HourPeriod', 'DayPeriod', 'WeekPeriod',
     'TenDaysPeriod', 'MonthPeriod', 'QuarterPeriod', 'HalfYearPeriod', 'YearPeriod'))
TURNOVER_RESOURCE_SUFFIXES = ('Turnover', 'Receipt', 'Expense')
# Метка ресурса в виртуальной таблице _DrCrTurnover регистра бухгалтерии. Там она стоит НЕ в конце
# имени, а перед Dr/Cr: СуммаTurnover -> Сумма, ВалютнаяСуммаTurnoverDr -> ВалютнаяСуммаDr.
DR_CR_TURNOVER_MARKER = 'Turnover'

def _check_object_is_table_part(base_name:str, complextypes: dict[str, list[str]]):
    """
    Если найден блок метаданных с таким же именем и с постфиксом _RowType, значит это табличная часть
    """
    row_type = complextypes.get(base_name + '_RowType')
    return row_type is not None

def _classify_register_fields(base_name: str, properties: dict, complextypes: dict[str, list[str]]):
    """
    Определить измерения, ресурсы и реквизиты по описаниям виртуальных таблиц.

    Используются _Balance, _Turnover и _DrCrTurnover; данные этих таблиц здесь
    не читаются. Возвращается тройка списков (dimensions, resources, attributes).
    Если ни одного описания нет, возвращаются три пустых списка.
    """
    prop_names = set(properties)
    balance = complextypes.get(base_name + '_Balance')
    turnover = complextypes.get(base_name + '_Turnover')
    # Регистр бухгалтерии: _Balance/_Turnover у него сворачивают проводку в одну сторону
    # (Account_Key, ExtDimension1, ВалютнаяСуммаBalance), а в движении лежат пары Дт/Кт
    # (AccountDr_Key/AccountCr_Key, ВалютнаяСуммаDr/Cr) — по этим таблицам не опознаётся почти
    # ничего. Имена из _DrCrTurnover ложатся на движение один в один, поэтому для регистра
    # бухгалтерии классифицируем по ней.
    dr_cr_turnover = complextypes.get(base_name + '_DrCrTurnover')

    if balance is None and turnover is None and dr_cr_turnover is None:
        return [], [], []

    dimensions: list[str] = []
    resources: list[str] = []

    if dr_cr_turnover is not None:
        for f in dr_cr_turnover:
            if DR_CR_TURNOVER_MARKER in f:
                resources.append(f.replace(DR_CR_TURNOVER_MARKER, '', 1))
            elif f in TURNOVER_PERIOD_FIELDS or f in SYSTEM_REGISTER_FIELDS or f.endswith('_Type'):
                continue
            else:
                dimensions.append(f)

    if balance is not None:
        for f in balance:
            if f.endswith('Balance'):
                resources.append(f[:-len('Balance')])
            elif not f.endswith('_Type'):
                dimensions.append(f)
    if turnover is not None:
        for f in turnover:
            suffix = next((s for s in TURNOVER_RESOURCE_SUFFIXES if f.endswith(s)), None)
            if suffix is not None:
                resources.append(f[:-len(suffix)])
            elif f in TURNOVER_PERIOD_FIELDS or f in SYSTEM_REGISTER_FIELDS or f.endswith('_Type'):
                continue
            else:
                dimensions.append(f)

    # Оставляем только реально присутствующие в движениях поля, без дублей (порядок сохраняем).
    dimensions = [d for d in dict.fromkeys(dimensions) if d in prop_names]
    resources = [r for r in dict.fromkeys(resources) if r in prop_names]
    used = set(dimensions) | set(resources) | SYSTEM_REGISTER_FIELDS
    attributes = [f for f in properties if f not in used and not f.endswith('_Type')]
    return dimensions, resources, attributes




class MetadataObject(UserDict):
    """Описание одного объекта 1С: поля и их типы, первичный ключ, состав полей регистра."""

    def __init__(self, name, properties, primary_key, object_key=None,
                 dimensions=None, resources=None, attributes=None, is_table_part = False):
        super().__init__(properties)
        self.name = name
        self.primary_key = primary_key
        # Ключ для scoped-удаления при merge (см. _get_object_key):
        # регистр -> Recorder(+Recorder_Type), табличная часть -> Ref_Key,
        # документ/справочник -> None (одна запись, delete не нужен).
        self.object_key = object_key
        # Классификация полей регистра (см. _classify_register_fields); для не-регистров пусто.
        # Имена — оригинальные (1С), маппятся NameMapper-ом при использовании, как object_key.
        self.dimensions = dimensions or []   # измерения
        self.resources = resources or []     # ресурсы
        self.attributes = attributes or []   # реквизиты

        self.is_table_part = is_table_part


    def get_column_types(self) -> dict[str, Any]:
        """Вернуть SQLAlchemy-типы для полей объекта под их исходными именами 1С."""
        return {col: type_mapping[typ] for col, typ in self.data.items()}



class MetadataReader(UserDict):
    """
    Состав опубликованных объектов 1С и их состояние в БД.

    Читает $metadata, раздаёт имена колонок через NameMapper и ведёт таблицу
    onecdc_metadata_objects: когда объект выгружался целиком, кто выгружает его сейчас, заказана
    ли выгрузка. Объекты лежат в самом ридере по полному имени, поэтому он UserDict.

    Args:
        odata_url: Корневой URL OData-публикации 1С.
        odata_auth: Пара (пользователь, пароль); `None` — без аутентификации.
        request_timeout: HTTP-таймаут в секундах; `None` — (60, 900) для соединения и чтения.
        engine: SQLAlchemy Engine целевой БД; `None` — читать метаданные без реестра в БД.
        schema: Схема реестра в БД; `None` — схема по умолчанию.
        temp_schema: Сохраняется для совместимости; не задаёт схему таблиц при записи реестра.
        name_mapper: Общий `NameMapper`; при `None` создаётся из `engine` и `schema`.
        verify_ssl: Проверять сертификат 1С (True), указать путь к PEM или отключить проверку (False).
        max_response_bytes: Предел тела `$metadata` в байтах; `None` снимает ограничение.
    """

    def __init__(self, odata_url:str, odata_auth: tuple[str, str] | None = None,
                 request_timeout: float | None = None,
                 engine: Engine | None = None, schema: str | None = None,
                 temp_schema: str | None = None, name_mapper: "NameMapper | None" = None,
                 *, verify_ssl: bool | str = True, max_response_bytes: int | None = MAX_RESPONSE_BYTES):
        super().__init__()
        self.odata_url=odata_url
        # Пара (пользователь, пароль) уходит в requests не кортежем, а своим заголовком:
        # его Basic кодируется в latin-1 и падает на кириллице (см. odata_auth_header).
        self.odata_auth = odata_auth_header(odata_auth)
        self.request_timeout=request_timeout
        self.max_response_bytes = max_response_bytes
        self.verify_ssl = check_verify_ssl(verify_ssl)
        # В конструкторе метаданные НЕ загружаются (без сетевого запроса), чтобы недоступность 1С
        # на старте не роняла процесс. Загрузка — get_metadata(), которая выставляет is_loaded=True.
        self.is_loaded = False
        # get_metadata может вызываться лениво из фоновых потоков full_load (новый объект/поле)
        # параллельно с основным циклом — сериализуем перестроение словаря.
        self._lock = threading.Lock()
        self.on_types_changed = None
        # Об исчезнувших объектах предупреждаем один раз на объект, а не на каждое перечитывание
        # метаданных (см. _warn_about_absent).
        self._absent_reported: set[str] = set()

        # Маппер имён — один на процесс, а не по месту вызова: он ведёт реестр заявок
        # onecdc_name_claims (см. name_mapper), и отдельные экземпляры зря перечитывали бы его
        # и грели каждый свой кэш. Репликатор передаёт сюда свой; без engine получается
        # offline-маппер, который считает транслит и в реестр не ходит.
        self.name_mapper = name_mapper if name_mapper is not None else NameMapper(engine, schema)

        # Реестр объектов и состояния полной выгрузки (onecdc_metadata_objects). Ведётся, только если
        # передан engine (в библиотечном/тестовом сценарии без БД метаданные читаются как раньше).
        # Членство в плане обмена определяется эмпирически — по приходу объекта в пакете SelectChanges
        # (require_full_load_if_new). Состав реестра синхронизируется с $metadata через dbmerge
        # (delete: пропавшие объекты удаляются, merged_on ведёт dbmerge).
        # Таблицу создаёт сам dbmerge при первой sync; objects_table — её Table-описание оттуда же.
        self.engine = engine
        self.schema = schema
        # Схема промежуточных таблиц dbmerge (см. DBWriter); None — схема данных.
        self.temp_schema = temp_schema
        self.objects_table = None


    def _read_metadata_item_properties(self, item:dict, item_name: str | None = None):
        """
        Читаем поля объекта метаданных
        """
        item_name = item_name or item.get('@Name')
        item_properties = item.get('Property') or []

        properties = {}
        for item_property in item_properties:
            property_name = item_property['@Name']
            declared_type = item_property['@Type']

            property_type = declared_type.removeprefix(TYPE_PREFIX)

            if GUESS_UUID_TYPES:
                if property_name=='Recorder':
                    # Принудительно ставим Uuid для регистраторов, т.к. 1С почему-то присылает String
                    property_type='Guid'

            if property_type in type_mapping:
                properties[property_name] = property_type
            elif property_type.startswith(IGNORED_TYPES):
                # ожидаемо не отображается в колонку (табличная часть / media-link), не ошибка
                logger.debug(f'Property {item_name}.{property_name} of type {property_type} '
                             f'is not stored as a column')
            else:
                # Неизвестный тип берём строкой, а не выбрасываем поле. Выбрасывание стоило дорого
                # и не там, где кажется: поле пропадало и из ключа объекта (_read_metadata_item_key
                # берёт из ключа только то, что уцелело здесь). Пустой ключ означал «сохранить
                # невозможно», но выглядел как «сохранять нечего» — пакет подтверждался, данные
                # исчезали с одной строкой в логе. Усечённый ключ был не лучше: две разные записи
                # 1С получали один ключ, и в следующем пакете вторая затирала первую.
                #
                # Строкой безопасно: в m:properties 1С всё равно присылает текст, приводить его
                # не к чему, и упасть на вставке нечем. Данные при этом сохраняются, а не теряются.
                # Структура (StandardODATA.*) заведёт пустую колонку — маршрутизация в парсере идёт
                # по значению, а не по метаданным, и словарь в запись не попадёт. Это дешевле, чем
                # отдельная ветка, а ключ остаётся целым в любом случае.
                # В сообщении тип как объявлен, с префиксом: по 'Time' не понять, что искать,
                # а по 'Edm.Time' видно и пространство имён, и что это примитив платформы.
                logger.warning(f'Property {item_name}.{property_name} has unknown type '
                               f'{declared_type}, storing it as String. Add the type to '
                               f'type_mapping if a proper column type is needed')
                properties[property_name] = 'String'
            
        if GUESS_UUID_TYPES:
            # list(): ниже в properties добавляется соседняя колонка <поле>_Value.
            for property_name in list(properties.keys()):
                # Если мы видим что есть поле с постфиксом Type, то значит
                # ищем такое же поле без постфикса, т.к. в этом случае это составной тип и нужно
                # изменить поле на Uuid т.к. 1С почему-то присылает String
                if property_name.endswith('_Type'):
                    uuid_property_name = property_name.removesuffix('_Type')
                    if uuid_property_name in properties.keys():
                        if uuid_property_name in RECORDER_FIELDS:
                            # Регистратор — тоже составное поле, но примитивом он не бывает
                            # никогда: это всегда ссылка на документ. Значит и текстовым его
                            # делать незачем, и соседняя колонка была бы вечным дублем. Оставляем
                            # как было — ссылкой.
                            #
                            # Исключение не косметическое: Recorder входит в первичный ключ
                            # каждого регистра по регистратору, и смена его типа отправила бы в
                            # архив все такие таблицы разом, с полной перевыгрузкой каждой
                            # (см. DBWriter._retype_changed_columns).
                            properties[uuid_property_name] = 'Guid'
                            continue
                        # Составной тип бывает не только ссылочным: у «Дополнительных реквизитов»
                        # в Значение лежат и ссылки, и числа/строки/даты (тип видно в Значение_Type).
                        #
                        # Поэтому само поле — строка, и в нём всегда лежит значение как пришло.
                        # Иначе примитив в нём не помещался: раньше поле объявлялось uuid,
                        # значение уходило в соседнюю колонку, а здесь оставался NULL — и если
                        # поле входило в первичный ключ, две записи с разными значениями получали
                        # один и тот же ключ (нулевой guid) и склеивались.
                        #
                        # Ссылка дополнительно кладётся в соседнюю <поле>_Guid: по ней джойнятся
                        # ключи других таблиц, а это основной сценарий. Колонка заводится всегда,
                        # чтобы состав таблицы не зависел от того, попался ли примитив в первой
                        # прочитанной пачке.
                        properties[uuid_property_name] = 'String'
                        properties[uuid_property_name + COMPOSITE_GUID_SUFFIX] = 'Guid'


        return properties

    def _read_metadata_item_key(self, item:dict, properties: dict, item_name: str | None = None):
        """
        Читаем список ключевых полей объекта метаданных.

        Ключ обязан разобраться целиком: без полного ключа нет идентичности строки, а значит
        merge либо не сможет записывать данные, либо склеит разные записи 1С в одну. Раньше недостающие
        поля просто отбрасывались вместе с ключом, и обе беды случались молча.

        После того как неизвестный тип стал строкой (см. _read_metadata_item_properties), поле
        ключа может не найтись только у метаданных, которым нельзя доверять: Key ссылается на
        необъявленное поле либо на тип, у которого колонки не бывает (Collection/Stream). Поэтому
        здесь ERROR, а не warning: это не свойство данных, а поломка на стороне источника.
        """
        item_key = (item.get('Key') or {}).get('PropertyRef')
        # Ключа может не быть (например, у сущности без объявленного Key) — тогда пустой список,
        # иначе обращение к key_fields ниже упало бы с UnboundLocalError.
        key_fields = ([k.get('@Name') for k in item_key if k.get('@Name') is not None]
                      if item_key else [])

        missing = [k for k in key_fields if k not in properties]
        if missing:
            logger.error(f'Key of {item_name or item.get("@Name")} refers to fields that are not '
                         f'stored as columns: {missing}. Rows of this object cannot be identified, '
                         f'so they will be skipped or merged into one another')

        return {k: properties[k] for k in key_fields if k in properties}


    def _get_object_key(self, item_name: str, properties: dict, primary_key: dict):
        """
        Ключ для scoped-удаления при merge (delete_condition в dbmerge).
        Изменения приходят группами, которые целиком заменяют существующие строки:
        - регистр: набор записей одного регистратора -> Recorder (+ Recorder_Type) либо
          Recorder_Key, смотря как 1С назвала поле регистратора (см. RECORDER_FIELDS);
        - табличная часть (ключ Ref_Key + ещё поля) -> Ref_Key владельца;
        - документ/справочник (единственная запись по Ref_Key) -> None, удаление не нужно;
        - независимый регистр сведений -> None: регистратора у него нет, запись приходит поодиночке
          и адресуется полным первичным ключом, то есть группы, которую надо чистить, не существует.
        """
        if item_name.startswith(REGISTER_TYPES):
            return [c for c in RECORDER_FIELDS if c in properties] or None
        if 'Ref_Key' in primary_key and len(primary_key) > 1:
            return ['Ref_Key']
        return None

    def get_metadata(self, *, if_snapshot=None):
        """
        Запрашиваем метаданные всех доступных объектов из odata и (если задан engine) синхронизируем
        реестр onecdc_metadata_objects с актуальным составом $metadata.
        Можно вызывать повторно для обновления (при появлении нового объекта/поля — см. data_reader);
        под блокировкой, т.к. вызывается и из фоновых потоков full_load. В конце is_loaded=True.

        В логе помечается своим режимом (METADATA), а не режимом вызвавшей операции: чтение
        $metadata общее для пакета изменений и полной выгрузки, и метка CHANGES на нём вводила бы
        в заблуждение.
        """
        with self._lock, load_mode(LOAD_MODE_METADATA):
            if if_snapshot is not None and self.data is not if_snapshot:
                return
            previous = self.data
            objects = self._fetch_and_parse_metadata()
            # подмена целиком, а не пополнение на месте. Словарь читают чужие потоки — фоновая
            # выгрузка перебирает его на каждой странице (Replicator._full_load_tables), — и
            # блокировку они не берут. Пополнение под ними давало
            # «RuntimeError: dictionary changed size during iteration», то есть обрыв полной
            # выгрузки посреди прогона: на крупном объекте это часы работы впустую. Подмена ссылки
            # неделима, и читатель видит либо старый словарь целиком, либо новый.
            #
            # Заодно из памяти уходит объект, пропавший из $metadata: раньше словарь только
            # пополнялся, и пропавший жил до перезапуска. Это было безопасно ровно потому, что
            # реестр синхронизировался удалением строк, — теперь он их помечает (см. _sync_objects),
            # и состояние выгрузки исчезновение объекта переживает.
            if self.engine is not None:
                self._sync_objects(list(objects), snapshot=objects)
            if self.is_loaded and self.on_types_changed is not None:
                changes = {}
                for name in previous.keys() & objects.keys():
                    old, new = previous[name], objects[name]
                    changed = {field: (old[field], new[field]) for field in old.keys() & new.keys()
                               if old[field] != new[field]}
                    if changed:
                        changes[name] = changed
                if changes:
                    self.on_types_changed(objects, changes)
            # Не теряем разницу типов, если синхронизация или постановка заказа не удалась.
            self.data = objects
            self.is_loaded = True

    def _fetch_and_parse_metadata(self) -> dict:
        """Читает $metadata и собирает новый словарь объектов, не трогая текущий.

        Отдельный словарь, а не запись в self: пока сборка идёт, читатели работают со старым, а
        неудача на середине (сеть, неполный ответ) не оставляет словарь наполовину разобранным.
        Публикует его вызывающий одной подменой ссылки (см. get_metadata)."""
        logger.info('Requesting metadata from 1C ODATA')
        
        url = f'{self.odata_url}/$metadata'
        with requests.get(url, auth=self.odata_auth, stream=True, **tls_options(self.verify_ssl),
                          timeout=resolve_timeout(self.request_timeout)) as response:
            raise_for_status(response, '$metadata')
            body = read_within_limit(response, self.max_response_bytes, '$metadata')
        logger.info('Metadata received (%s)', format_bytes(len(body)))
        root = parse_odata(body, 'edmx:Edmx', '$metadata',
                           ('Schema', 'Property', 'PropertyRef', 'ComplexType', 'EntityType'))
        services = root.get('edmx:DataServices') if isinstance(root, dict) else None
        schemas = services.get('Schema') if isinstance(services, dict) else None
        if not schemas or not all(isinstance(s, dict) for s in schemas):
            raise ODataFormatError('$metadata: expected DataServices with Schema')
        types = {'EntityType': {}, 'ComplexType': {}}
        for schema in schemas:
            for kind, definitions in types.items():
                for item in schema.get(kind, []):
                    name = item.get('@Name') if isinstance(item, dict) else None
                    if not name or definitions.setdefault(name, item) != item:
                        raise ODataFormatError(f'$metadata: invalid or conflicting {kind} {name}')
        metadata_entity_types = types['EntityType'].values()
        # Виртуальные таблицы регистров (_Balance/_Turnover) приходят как ComplexType — нужны для
        # классификации полей регистра на измерения/ресурсы/реквизиты (см. _classify_register_fields).
        # Табличные части документов и справочников также приходят как ComplexType.
        complextypes = {ct.get('@Name'): [p.get('@Name') for p in (ct.get('Property') or [])]
                        for ct in types['ComplexType'].values()}


        # Имена всех EntityType — по ним отличается независимый регистр от регистраторного:
        # у регистраторного рядом лежит <Имя>_RecordType, у независимого его нет (см. ниже).
        entity_type_names = {i.get('@Name') for i in metadata_entity_types}

        objects: dict[str, MetadataObject] = {}
        for item in metadata_entity_types:

            item_name = item.get('@Name')

            if item_name.startswith(REGISTER_TYPES) and item_name.endswith("_RecordType"):
            # регистр с постфиксом RecordType содержит описание полей регистра и описание ключа
                item_name = item_name.removesuffix("_RecordType")
                properties = self._read_metadata_item_properties(item, item_name)
                primary_key = self._read_metadata_item_key(item, properties, item_name)
                object_key = self._get_object_key(item_name, properties, primary_key)
                dimensions, resources, attributes = _classify_register_fields(
                    item_name, properties, complextypes)
                objects[item_name] = MetadataObject(item_name, properties, primary_key, object_key,
                                                 dimensions, resources, attributes)

            elif (item_name.startswith(REGISTER_TYPES)
                  and not item_name.endswith(METADATA_POSTFIXES)
                  and item_name + '_RecordType' not in entity_type_names):
            # Независимый регистр сведений: _RecordType 1С для него не публикует, поля и ключ
            # (измерения + Period, если регистр периодический) лежат прямо в самом EntityType.
            # Проверка именно на отсутствие соседнего _RecordType, а не на состав полей: у
            # регистраторного регистра EntityType без постфикса тоже есть, но описывает он не
            # запись, а набор записей регистратора (Recorder + коллекция RecordSet), и брать
            # ключ оттуда нельзя.
                properties = self._read_metadata_item_properties(item, item_name)
                primary_key = self._read_metadata_item_key(item, properties, item_name)
                object_key = self._get_object_key(item_name, properties, primary_key)
                dimensions, resources, attributes = _classify_register_fields(
                    item_name, properties, complextypes)
                objects[item_name] = MetadataObject(item_name, properties, primary_key, object_key,
                                                 dimensions, resources, attributes)

            elif (item_name.startswith(ENTITY_TYPES)
                  and not item_name.endswith(METADATA_POSTFIXES)):
            # если документ или справочник без постфикса, то
            # читаем его описание полей и ключ
            # (также может быть табличная часть документа или справочника)
                properties = self._read_metadata_item_properties(item, item_name)
                primary_key = self._read_metadata_item_key(item, properties, item_name)
                object_key = self._get_object_key(item_name, properties, primary_key)
                is_table_part = _check_object_is_table_part(item_name, complextypes)
                objects[item_name] = MetadataObject(item_name, properties, primary_key, object_key, 
                                                 is_table_part=is_table_part)

        if not objects:
            raise ODataFormatError('$metadata: no supported entities')
        return objects

    # --- Реестр объектов и состояния полной выгрузки (onecdc_metadata_objects) ---

    def owner_of(self, object_full_name: str, *, snapshot=None) -> str | None:
        """
        Владелец табличной части, либо None — объект самостоятельный.

        Табличные части 1С публикует отдельными объектами с именем «владелец_ЧастьИмени», поэтому
        владелец ищется как самое длинное известное имя, являющееся префиксом: у документа с
        подчёркиванием в собственном имени короткий префикс мог бы совпасть с чужим объектом.

        Нужно там, где часть обязана разделить судьбу владельца: под полной выгрузкой владельца
        его части пишутся той же страницей (см. Replicator._full_load_tables — обратное
        отображение), и режим записи у них должен быть тот же.
        """
        objects = self.data if snapshot is None else snapshot
        obj = objects.get(object_full_name)
        if obj is None or not obj.is_table_part:
            return None
        candidates = [name for name in objects
                      if name != object_full_name and object_full_name.startswith(name + '_')]
        return max(candidates, key=len) if candidates else None

    def resolve_object_name(self, name: str) -> str:
        """
        Имя объекта 1С по тому, что передал вызывающий: принимается и имя 1С как есть
        (`Document_ЗаказКлиента`), и имя таблицы в БД (`Document_ZakazKlienta`).

        Имя таблицы удобно брать из onecdc_metadata_objects.object_full_name_en; оно же
        используется в подписках обработчиков `ON`. Для обратного поиска перебираются объекты
        метаданных и сравниваются имена таблиц, полученные через NameMapper. Это учитывает
        закреплённые в реестре имена, включая суффиксы для длинных имён и коллизий.

        Если объект не найден, вызывает ValueError с описанием обеих допустимых форм имени.
        Проверка на этом этапе помогает сразу найти ошибку в настройках. Раньше неверное имя
        вызывало ошибку «no primary key» уже в середине прогона, скрывая причину сбоя.
        """
        if name in self:
            return name
        mapper = self.name_mapper
        matches = [candidate for candidate in self if mapper.map_object_name(candidate) == name]
        if len(matches) == 1:
            return matches[0]
        if matches:
            # Транслит длинного имени усекается с хэшем, так что совпасть у двух объектов он может
            # только теоретически. Но выбирать тут наугад нельзя: выгрузка ушла бы не в тот объект.
            raise ValueError(f"Object {name!r} is ambiguous: {', '.join(sorted(matches))}")
        raise ValueError(f"Object {name!r} not found in 1C metadata; expected a 1C name like "
                         f"'Document_ЗаказКлиента' or a table name like 'Document_ZakazKlienta' "
                         f"(see onecdc_metadata_objects.object_full_name / object_full_name_en)")

    def resolve_field_name(self, object_name: str, field: str) -> str:
        """
        Имя поля 1С по имени поля или колонки в БД — то же правило, что у resolve_object_name.
        object_name должен быть уже разрешён (имя 1С).
        """
        fields = self.get(object_name) or {}
        if field in fields:
            return field
        mapper = self.name_mapper
        matches = [candidate for candidate in fields
                   if mapper.map_field_name(candidate, object_name) == field]
        if len(matches) == 1:
            return matches[0]
        if matches:
            raise ValueError(f"Field {field!r} of {object_name} is ambiguous: "
                             f"{', '.join(sorted(matches))}")
        raise ValueError(f"Field {field!r} not found in {object_name}; expected a 1C name like "
                         f"'Дата' or a column name like 'Data' "
                         f"(see onecdc_metadata_objects.fields / fields_en)")

    def _sync_objects(self, object_names: list[str], *, snapshot=None) -> None:
        """
        Синхронизирует реестр с актуальным составом $metadata через dbmerge (delete): новые объекты
        вставляются, пропавшие из метаданных — удаляются из таблицы реестра.
        """
        if not object_names:
            return

        # object_type (префикс имени) — неключевая колонка. Колонки full_load передаём только
        # для создания таблицы/первой вставки и исключаем из UPDATE (skip_update_fields).
        # object_full_name_en — транслитерированное имя (= имя таблицы в БД); fields/fields_en — JSON-списки
        # полей объекта: оригинальные имена 1С и их транслит (= имена колонок в БД). Для удобного
        # просмотра состава объекта. Все три синхронизируются с $metadata.
        mapper = self.name_mapper
        objects = self.data if snapshot is None else snapshot
        # Закрепляем имена всей конфигурации одной пачкой — иначе первый запуск на крупной базе
        # 1С тратит по транзакции на каждое из десятков тысяч имён (см. NameMapper.prefetch).
        # Заявляются все объекты $metadata, а не только те, что в плане обмена: так распределение
        # имён не зависит от того, какой объект случился первым.
        mapper.prefetch(SCOPE_OBJECT, object_names)
        for object_full_name in object_names:
            # Область уникальности колонок — объект, поэтому и пачка на объект (см. field_scope).
            mapper.prefetch(field_scope(object_full_name), objects.get(object_full_name) or {})
        # На json-колонке dbmerge сравнивает значения через IS DISTINCT FROM; у Postgres-типа json
        # нет оператора равенства — берём jsonb.
        json_type = JSONB() if self.engine.dialect.name == 'postgresql' else JSON()
        data = []
        for object_full_name in object_names:
            obj = objects.get(object_full_name)
            field_names = list(obj.keys()) if obj is not None else []
            object_name, object_type = parse_object_full_name(object_full_name)
            data.append({
                'object_full_name': object_full_name, 
                'object_full_name_en': mapper.map_object_name(object_full_name),
                'object_name': object_name,
                'object_type': object_type,
                'fields': field_names,
                'fields_en': [mapper.map_field_name(f, object_full_name) for f in field_names],
                # эти значения устанавливаются только при insert, из update они исключены
                'received_via_cdc': False, 'full_load_is_required': False, 'last_full_load_dt': None,
                'full_load_requested_at': None,
                'full_load_request_reason': None, 'last_full_load_reason': None,
                'last_full_load_rows_modified': None, 'last_full_load_minutes': None,
                # Захват объекта под выгрузку (см. full_load_claim): ставится и снимается только
                # тем, кто выгружает, поэтому здесь — лишь значения для вставки новой строки.
                'full_load_owner': None, 'full_load_heartbeat_at': None})
            
        # dbmerge добавляет недостающие колонки в существующий реестр, в том числе nullable
        # full_load_requested_at. Старые заказы сохраняют свой флаг и получают NULL.
        with dbmerge(engine=self.engine, table_name=METADATA_OBJECTS_TABLE, data=data,
                     key=['object_full_name'],
                     # помечаем, а не удаляем. В строке реестра лежит не только описание объекта,
                     # но и его состояние: захват под полную выгрузку (владелец + отметка живости),
                     # отметка «выгружался целиком», заказ выгрузки, метрики. Удаление уносило всё
                     # это разом — а объект пропадает из $metadata не только навсегда: состав
                     # OData переустанавливают внешней обработкой, и на секунды публикация неполна.
                     #
                     # Цена была велика и молчалива. Захват держит один процесс, а удаляет строку
                     # другой — и первый об этом не узнает: его heartbeat обновит ноль строк, для
                     # него это неотличимо от успеха. Строка вернётся с пустым владельцем, и объект
                     # спокойно захватит кто угодно, начав выгружать его параллельно первому. То
                     # есть исключительность снималась извне, без участия обоих процессов. А
                     # mark_full_loaded в конце прогона тоже обновлял ноль строк, и объект
                     # выглядел ни разу не выгруженным — то есть уходил в выгрузку по новой.
                     delete_mode='mark', delete_mark_field='absent_from_metadata',
                     merged_on_field='merged_on', schema=self.schema,
                     data_types={'object_full_name': String(),
                                 'object_name': String(),
                                 'object_type': String(),
                                 'object_full_name_en': String(), 
                                 'fields': json_type,
                                 'fields_en': json_type,
                                 'received_via_cdc': Boolean(),
                                 'full_load_is_required': Boolean(),
                                 **_FULL_LOAD_TIMESTAMPS,
                                 'full_load_request_reason': String(),
                                 'last_full_load_reason': String(),
                                 'last_full_load_rows_modified': Integer(),
                                 'last_full_load_minutes': Float(),
                                 'full_load_owner': String(),
                                 'absent_from_metadata': Boolean(),
                                 # Отметка merge — момент, а не настенное время
                                 # (см. DB_NOW_WITH_TIMEZONE).
                                 'merged_on': DateTime(timezone=True)
                                 },
                     skip_update_fields=['received_via_cdc', 'full_load_is_required', 'last_full_load_dt',
                                         'full_load_requested_at',
                                         'full_load_request_reason', 'last_full_load_reason',
                                         'last_full_load_rows_modified',
                                         'last_full_load_minutes',
                                         'full_load_owner',
                                         'full_load_heartbeat_at']) as merge:
            result = merge.exec()
            table = merge.table
        self.objects_table = self._migrate_metadata_schema(table, objects)
        if result is not None and result.deleted_row_count:
            self._warn_about_absent(result.deleted_row_count)

    def _migrate_metadata_schema(self, table: Table, objects) -> Table:
        """Применяет изменения схемы метаданных, которые не выполняет dbmerge.

        Каждый шаг проверяет свою применимость и возвращает актуальное описание таблицы.
        """
        if self.objects_table is None or 'pending_cdc_message' in table.c:
            expected = Table(table.name, MetaData(),
                             *(Column(name, typ) for name, typ in _FULL_LOAD_TIMESTAMPS.items()),
                             schema=table.schema)
            if align_timestamp_columns(self.engine, expected):
                table = Table(table.name, MetaData(), schema=table.schema, autoload_with=self.engine)
            table = self._migrate_pending_cdc_message(table)
            self._restore_cdc_history(table, objects)
        return table

    def _restore_cdc_history(self, table, objects):
        # NULL остаётся только у старых строк. После успешного переноса журнал больше не читаем.
        c = table.c
        with self.engine.begin() as conn:
            unknown = c.received_via_cdc.is_(None)
            if not conn.scalar(select(1).select_from(table).where(unknown).limit(1)):
                return
            seen = False
            if inspect(conn).has_table(REPLICATOR_LOG, schema=table.schema):
                log = Table(REPLICATOR_LOG, MetaData(), schema=table.schema, autoload_with=conn).c
                # До 2.4.0 успешное сохранение отмечалось только временем завершения.
                completed = log.finished_at.is_not(None)
                if 'status' in log:
                    completed = (log.status == 'completed') | (log.status.is_(None) & completed)
                history = select(log.object).where(log.type == LOAD_TYPE_CHANGES,
                                                   completed, log.object.is_not(None))
                seen = c.object_full_name.in_(history.distinct())
                parts = [name for name, obj in objects.items() if obj.is_table_part]
                if parts:
                    seen = seen & c.object_full_name.not_in(parts)
            conn.execute(update(table).where(unknown).values(received_via_cdc=seen))

    def _migrate_pending_cdc_message(self, table: Table) -> Table:
        """Перенос отметок 2.4.0 и удаление колонки — одна транзакция."""
        with self.engine.begin() as conn:
            columns = inspect(conn).get_columns(table.name, schema=table.schema)
            if not any(c['name'] == 'pending_cdc_message' for c in columns):
                if 'pending_cdc_message' in table.c:
                    return Table(table.name, MetaData(), schema=table.schema, autoload_with=conn)
                return table
            name = conn.dialect.identifier_preparer.format_table(table)
            # Другой репликатор мог закончить миграцию, пока мы ждали блокировку.
            conn.exec_driver_sql(f'LOCK TABLE {name} IN ACCESS EXCLUSIVE MODE')
            legacy = Table(table.name, MetaData(), schema=table.schema, autoload_with=conn)
            if 'pending_cdc_message' in legacy.c:
                c = legacy.c
                conn.execute(update(legacy).where(c.pending_cdc_message.is_not(None))
                             .values(received_via_cdc=True))
                conn.execute(update(legacy).where(
                    c.pending_cdc_message.is_not(None), c.last_full_load_dt.is_(None),
                    c.full_load_is_required.is_not(True)).values(
                        full_load_is_required=True, full_load_requested_at=func.clock_timestamp(),
                        full_load_request_reason=func.concat('object from SelectChanges package ',
                            c.pending_cdc_message, ' has never been fully loaded')))
                conn.exec_driver_sql(f'ALTER TABLE {name} DROP COLUMN IF EXISTS pending_cdc_message')
            return Table(table.name, MetaData(), schema=table.schema, autoload_with=conn)

    def _warn_about_absent(self, marked: int) -> None:
        """
        Сообщает об объектах, пропавших из `$metadata`. Один раз на объект: имена берём из самой
        таблицы, потому что dbmerge отдаёт только количество.

        Молчать нельзя. Исчезновение объекта из публикации — это либо ошибка настройки состава
        OData, либо осознанное решение; в обоих случаях оно означает, что изменения по объекту
        больше не поедут, а его таблица останется в схеме как есть.
        """
        table = self.objects_table
        with self.engine.begin() as conn:
            names = list(conn.execute(select(table.c.object_full_name)
                                      .where(table.c.absent_from_metadata.is_(True))).scalars())
        fresh = [name for name in names if name not in self._absent_reported]
        self._absent_reported.update(names)
        if fresh:
            logger.warning(
                "Objects are gone from $metadata and marked as absent in the registry (%s of %s "
                "just now): %s. Their changes will no longer arrive; their tables and their state "
                "(full load claim, history) are left untouched",
                marked, len(names), ', '.join(sorted(fresh)))

    def record_cdc_objects(self, names: set[str]) -> None:
        """Запомнить владельцев из сохранённого пакета, независимо от автоматических выгрузок."""
        t = self.objects_table
        if not names or t is None:
            return
        with self.engine.begin() as conn:
            conn.execute(update(t).where(t.c.object_full_name.in_(names),
                                         t.c.received_via_cdc.is_not(True)).values(received_via_cdc=True))

    def require_full_load_if_new(self, object_full_name: str, *, enabled: bool = True,
                                 reason: str = 'Object has never been fully loaded') -> bool:
        """
        Помечает объект как требующий полной выгрузки, если он ещё ни разу не выгружался целиком
        (last_full_load_dt IS NULL). Вызывается на каждый объект пакета SelectChanges — это и есть
        признак членства в плане обмена. Ключ реестра — полное имя (object_full_name): регистр и
        документ могут иметь одинаковое короткое имя. Если строки ещё нет (объект пришёл в пакете
        раньше, чем его увидела sync) — перечитываем метаданные (sync заведёт строку) и помечаем.
        Возвращает True для нового заказа, а при enabled=False — нужно ли предупредить
        об объекте без полной выгрузки и без уже существующего заказа.
        """
        return bool(self.request_new_objects([object_full_name], enabled=enabled, reason=reason))

    def request_new_objects(self, names, *, enabled: bool, reason: str,
                            deferred: set[str] | None = None) -> set[str]:
        """Один снимок состояний на пакет. Не трогаем уже назначенные заказы и их причины."""
        names = set(names)
        if not names or (not enabled and self.objects_table is None):
            return names
        for attempt in range(2):
            t = self.objects_table
            with self.engine.connect() as conn:
                rows = conn.execute(select(t.c.object_full_name, t.c.last_full_load_dt,
                                           t.c.full_load_is_required).where(
                    t.c.object_full_name.in_(names))).all()
            missing = names - {r.object_full_name for r in rows}
            if not enabled or not missing:
                break
            if attempt:
                if deferred is None:
                    raise RuntimeError(f'Missing registry entries: {sorted(missing)}')
                deferred.update(missing)
            else:
                try:
                    self.get_metadata()
                except Exception:
                    if deferred is None:
                        raise
                    deferred.update(missing)
                    break
        new = {r.object_full_name for r in rows if not r.full_load_is_required
               and r.last_full_load_dt is None}
        if not enabled:
            return new | missing
        if not new:
            return set()
        with self.engine.begin() as conn:
            return set(conn.scalars(update(t).where(t.c.object_full_name.in_(new),
                t.c.last_full_load_dt.is_(None), t.c.full_load_is_required.is_not(True)).values(
                full_load_is_required=True, full_load_request_reason=reason,
                full_load_requested_at=func.clock_timestamp()).returning(t.c.object_full_name)))

    def require_full_load(self, object_full_name: str, *, reason: str = 'Manual request',
                          only_if_idle: bool = False) -> datetime | None:
        """
        Помечает объект как требующий полной выгрузки безусловно — в отличие от
        require_full_load_if_new, которая срабатывает только для ни разу не выгружавшихся.

        Нужно там, где уже загруженные данные обесценились не по вине источника: колонка сменила
        тип и старая отставлена в сторону, новая пуста (см. DBWriter._retype_changed_columns).
        Заказ снимет сам прогон выгрузки, как и для нового объекта.
        """
        table = self.objects_table
        if table is None:
            raise RuntimeError(f'Cannot queue {object_full_name}: object registry is not set up')
        where = table.c.object_full_name == object_full_name
        with self.engine.begin() as conn:
            row = conn.execute(select(table.c.full_load_is_required, table.c.full_load_request_reason,
                                      table.c.full_load_owner).where(where).with_for_update()).first()
            if row is None:
                raise RuntimeError(f'Cannot queue {object_full_name}: missing registry entry')
            if row.full_load_is_required and only_if_idle:
                return None
            reason = _request_reason(row, reason)
            return conn.execute(update(table).where(where).values(
                full_load_is_required=True, full_load_request_reason=reason,
                full_load_requested_at=func.clock_timestamp()).returning(
                    table.c.full_load_requested_at)).scalar_one()

    def start_full_load(self, name: str):
        """Снимок заказа и граница прогона под одной короткой блокировкой строки."""
        t = self.objects_table
        with self.engine.begin() as conn:
            row = conn.execute(select(t.c.full_load_is_required, t.c.full_load_request_reason,
                                      t.c.absent_from_metadata).where(
                t.c.object_full_name == name).with_for_update()).one()
            return row, conn.scalar(select(func.clock_timestamp()))

    def was_fully_loaded(self, object_full_name: str) -> bool:
        """
        Выгружался ли объект целиком хоть раз (last_full_load_dt заполнен).

        Отметка лежит в БД, а не в памяти процесса, поэтому переживает перезапуск: расписание,
        поднятое заново, не станет перечитывать историю второй раз. Строки в реестре нет — считаем,
        что не выгружался: реестр синхронизируется с $metadata, и её отсутствие значит «объекта ещё
        не видели», а не «уже загружен».
        """
        table = self.objects_table
        if table is None:
            # Реестр создаётся первой синхронизацией метаданных (get_metadata → _sync_objects), и
            # к этому моменту он обычно уже есть: расписание грузит метаданные, разбирая имена.
            # Если всё же нет — сведений о выгрузке у нас нет, и безопаснее считать, что её не было:
            # лишний раз прочитать объект целиком дешевле, чем остаться без истории.
            return False
        with self.engine.connect() as conn:
            row = conn.execute(select(table.c.last_full_load_dt)
                               .where(table.c.object_full_name == object_full_name)).first()
        return row is not None and row.last_full_load_dt is not None

    def list_full_load_required(self) -> list[str]:
        """
        Полные имена объектов, ожидающих полной выгрузки (full_load_is_required).

        Помеченные отсутствующими в `$metadata` исключаются: выгружать их негде — 1С такого объекта
        не отдаст. Заказ при этом НЕ снимаем: вернётся объект в публикацию — вернётся и он.
        """
        table = self.objects_table
        if table is None:
            # Реестра ещё нет: его заводит первая синхронизация метаданных, а до неё процесс может
            # и не дойти. Так живёт второй репликатор, поднятый на том же узле обмена: узел занят
            # чужой арендой, run_once выходит до чтения метаданных — и так каждый цикл, сколько бы
            # процесс ни работал. Очередь выгрузок run_forever при этом обслуживает по-прежнему и
            # приходит сюда. Заказывать нечего: пустой список, а не падение всего цикла.
            return []
        with self.engine.connect() as conn:
            return list(conn.execute(
                select(table.c.object_full_name)
                .where(table.c.full_load_is_required,
                       table.c.absent_from_metadata.is_not(True))).scalars())

    def mark_full_loaded(self, object_full_name: str, rows_modified: int | None = None,
                         minutes: float | None = None, *, started_at: datetime | None = None,
                         reason=None, owner=None, connection=None, recovery_at=None,
                         initial_reason=None) -> bool:
        """
        Фиксирует успешную полную выгрузку: ставит last_full_load_dt=now(), снимает требование и
        записывает метрики прогона. Ключ — полное имя (object_full_name), а не короткое: имена
        регистра и документа могут совпасть.

        rows_modified — сколько строк выгрузка на самом деле изменила (вставила, обновила, удалила).
        Это проверка самого CDC: если изменения поступают исправно, полная выгрузка находит ровно то,
        что уже лежит в БД, и значение должно быть 0. Ненулевое — повод разобраться, что не поступило.

        minutes — сколько прогон занял, дробное. Нужно, чтобы понимать цену перевыгрузки объекта и
        замечать деградацию.

        При переданном started_at заказ со временем не раньше старта сохраняется для следующего
        прогона. NULL — ручной или старый заказ без отметки времени; он считается выполненным.
        Без started_at вызов сохраняет прежнюю семантику: заказ снимается безусловно.
        """
        table = self.objects_table
        pending = False
        requested_at = None
        pending_reason = None
        if started_at is not None:
            newer_order = (table.c.full_load_is_required.is_(True)
                           & (table.c.full_load_requested_at >= started_at))
            if recovery_at is not None:
                newer_order &= table.c.full_load_requested_at != recovery_at
            pending = case((newer_order, True), else_=False)
            # Отделяем только точный префикс причин выполненного заказа. Внешний SQL
            # мог заменить текст целиком; совпадающий новый заказ тоже не теряем.
            remaining = table.c.full_load_request_reason
            if initial_reason:
                prefix = initial_reason + '\n'
                remaining = case((func.left(remaining, len(prefix)) == prefix,
                                  func.substr(remaining, len(prefix) + 1)), else_=remaining)
            pending_reason = case((newer_order, remaining), else_=None)
            requested_at = case((newer_order, table.c.full_load_requested_at), else_=None)
        where = table.c.object_full_name == object_full_name
        if owner is not None:
            where &= table.c.full_load_owner == owner
        with (self.engine.begin() if connection is None else nullcontext(connection)) as conn:
            return conn.execute(update(table).where(where)
                         .values(last_full_load_dt=func.now(), full_load_is_required=pending,
                                 last_full_load_reason=reason, full_load_request_reason=pending_reason,
                                 full_load_requested_at=requested_at,
                                 last_full_load_rows_modified=rows_modified,
                                 last_full_load_minutes=minutes)
                         .returning(table.c.full_load_is_required)).scalar_one()
