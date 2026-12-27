"""
Координация чтения изменений, полной выгрузки и записи данных в PostgreSQL.

Replicator связывает MetadataReader, ChangeReader, DataReader и DBWriter. Он управляет
арендой узла обмена, очередью полных выгрузок и уведомлениями обработчиков. Подтверждение
пакета выполняется после сохранения данных с учётом политики пропуска неразбираемых
и неподдерживаемых объектов; её ограничения описаны в README.md и DESIGN.md.
"""

import functools
import logging
import re
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

import requests
from dbmerge import mergeResult, MergeTracker
from sqlalchemy import Engine, Integer, MetaData, Numeric, Table, and_, exists
from sqlalchemy.exc import NoSuchTableError, OperationalError

from onecdc.metadata_reader import SUPPORTED_TYPES, MetadataReader, type_mapping
from onecdc.common_functions import (DB_NOW_WITH_TIMEZONE, ResponseTooLargeError,
                                     check_queue_guid, extract_error_text, format_bytes, format_duration,
                                     instance_owner, odata_datetime_value)
from onecdc.data_reader import (DataReader, SourceTypeError, FULL_LOAD_MESSAGE_NO,
                                IS_DELETED_OR_EMPTY_FIELD, MAX_RESPONSE_BYTES)
from onecdc.change_reader import ChangeReader, InvalidExchangeNode
from onecdc.full_load_claim import (CLAIM_HEARTBEAT_TTL, HEARTBEAT_FIELD,
                                    OWNER_FIELD, FullLoadClaim)
from onecdc.name_mapper import NameMapper
from onecdc.db_writer import DBWriter, save_order_key
from onecdc.db_logs import (DEFAULT_LOG_RETENTION_DAYS, LOAD_TYPE_CHANGES, LOAD_TYPE_FULL,
                            NODE_HEARTBEAT_FIELD,
                            NODE_KEY_FIELD, NODE_OWNER_FIELD, ReplicatorLog, _check_db_schema,
                            align_merge_timestamps,
                            create_table_if_absent,
                            exchange_nodes_table)
from onecdc.full_load_keys import (FullLoadKeys, drop_orphaned_keys_tables,
                                   mark_orphaned_table_part)
from onecdc.lease import Lease, lease_engine
from onecdc.stop_signal import StopSignal, install_signal_handlers, stop_requested
from onecdc.logging_config import _ensure_handler, get_logger, load_mode, LOAD_MODE_CHANGES, LOAD_MODE_FULL

logger = get_logger(__name__)

# Ретрай упавшего цикла (run_forever): экспоненциальная пауза вместо слепого повтора каждые
# interval секунд. Неудачный SelectChanges — это не бесплатная попытка: 1С успевает отработать
# минуты на таблице регистрации изменений, и повторы начинают накладываться друг на друга,
# порождая уже конфликты блокировок. Пауза удваивается до потолка и сбрасывается после успеха.
# Сколько циклов подряд объект может не разобраться, прежде чем пакет подтвердят без него.
# Не ноль — причина бывает временной (метаданные ещё не перечитались, объект вот-вот опубликуют),
# и терять изменения с первого раза незачем. Не бесконечность — иначе один объект держит весь план
# обмена, а backoff до получаса это ещё и маскирует (см. Replicator._package_is_blocked).
# Предел считается по циклам, а не по времени: длительность зависит от запросов и пауз.
PARSE_FAILURE_LIMIT = 3

BACKOFF_FACTOR = 2.0
DEFAULT_MAX_BACKOFF = 1800.0
# Пауза перед повтором полной выгрузки объекта, упавшей в фоне. Без неё цикл брался за тот же
# объект каждый interval (обычно минуту) и читал его с нуля — а прогон бывает на сотни страниц.
# Неустранимая беда (объект, который 1С не отдаёт целиком) давала так сутки непрерывной нагрузки
# без единой полезной записи, и в логе — по строке в минуту. Удваивается до DEFAULT_MAX_BACKOFF,
# сбрасывается успешной выгрузкой.
FULL_LOAD_RETRY_DELAY = 60.0

# HTTP-коды, при которых повтор того же запроса бессмысленен: права, адрес, состав запроса.
# Такие ошибки сразу уводят паузу на потолок — процесс живёт (перезапуск ничего не чинит),
# но 1С не долбим. Всё остальное (таймаут, обрыв, 5xx, конфликт блокировок) считаем временным.
PERMANENT_HTTP_CODES = frozenset((400, 401, 403, 404, 405, 501))

# Полная выгрузка: во сколько раз уменьшать страницу, если 1С не осилила запрос, и нижний предел.
# Страницу объекта 1С собирает целиком во временных файлах на сервере приложений, а её объём
# зависит не от batch_size, а от того, сколько строк тянется вместе с одной записью: у документа
# с табличными частями entry — это сотни строк, у регистраторного регистра — весь набор движений
# регистратора, а он бывает и в мегабайт. Универсального batch_size поэтому нет: при отказе
# уменьшаем страницу и повторяем, вплоть до одной записи за запрос — меньше уже некуда, entry
# неделима. Найденный размер запоминается на объект (_full_load_page_size), чтобы повторный
# прогон не начинал снова с batch_size и не жёг сервер заведомо провальными попытками.
FULL_LOAD_BATCH_DIVISOR = 4
FULL_LOAD_MIN_BATCH = 1

# Целевой вес страницы полной выгрузки и размер первой («пробной») страницы, пока вес entry
# неизвестен. Размер страницы подбирается по факту: после каждой страницы известен её вес и
# число entry, отсюда — сколько entry укладывается в бюджет. batch_size остаётся верхней
# границей. Просить у 1С сразу batch_size нельзя: у толстого объекта это гигабайты временных
# файлов на сервере приложений, и запрос падает ещё до того, как мы узнаем вес entry.
FULL_LOAD_TARGET_BYTES = 32 * 1024 * 1024
FULL_LOAD_PROBE_BATCH = 20

# Полная выгрузка режется на окна по периоду, а внутри окна страницы берутся через $skip. Смысл
# в том, что $skip дорог: 1С на каждый запрос строит выборку заново, сортирует и отбрасывает
# первые N строк, поэтому цена растёт квадратично по числу страниц. Фильтр по дате переводит
# запрос на индекс (Дата у документа, Период у регистра входят в него), и сортируется уже
# маленький кусок.
#
# Окно глубже этого числа страниц сужается: значит и в нём $skip уходит слишком далеко. Порог
# небольшой, потому что перечитывание уже прочитанных страниц — цена сужения, и платить за неё
# много раз не хочется.
FULL_LOAD_PARTITION_MAX_PAGES = 10

# Окна отмеряются В днях, а не календарными месяцами: месяц — единица неравномерная (28–31 день),
# и от неё нет никакой пользы, потому что окно всё равно подбирается по глубине, а не по календарю.
# Идём от свежих к старым, начальный размер — FULL_LOAD_WINDOW_DAYS; окно, упёршееся в лимит
# страниц, делится на FULL_LOAD_WINDOW_DIVISOR и перечитывается, вплоть до FULL_LOAD_WINDOW_MIN_DAYS
# (день — минимум, дальше дробить бессмысленно: внутри дня фильтр по дате уже ничего не отсекает).
#
# Только сужение, обратно окно не растёт. Причина та же, что у потолка размера страницы
# (_full_load_page_limit): вернувшись к прежнему размеру, мы снова упрёмся в лимит и заплатим за
# перечитывание ещё раз.
FULL_LOAD_WINDOW_DAYS = 30
FULL_LOAD_WINDOW_MIN_DAYS = 1
FULL_LOAD_WINDOW_DIVISOR = 3

# Сколько пустых окон подряд считать «дальше шагать не по чему»: обход прекращается, а остаток
# истории добирается одним сплошным чтением без нижней границы.
#
# Считаем их всегда, а не только когда границы периода у 1С не спросить (регистр, подчинённый
# регистратору: дата лежит внутри набора записей, и $orderby по ней платформа молча игнорирует —
# см. _supports_date_bounds). Полученной от 1С границе тоже нельзя верить как мере работы: в
# периоде встречается мусор — пустая дата 1С (0001-01-01) или промах пальцем (в демо-базе
# бухгалтерии есть запись за 0209 год). Одна такая запись растягивала обход на 22 тысячи окон.
# Граница остаётся полезной как признак последнего окна, когда история кончается честно.
FULL_LOAD_EMPTY_WINDOWS_TO_STOP = 3

# Поля, по которым выгрузка режется на периоды, если пользователь не задал своё: у документа это
# Date, у регистра — Period. Порядок важен: у регистра сведений бывают оба.
PARTITION_DATE_FIELDS = ('Date', 'Period')
# Поле периода записи регистра. У регистра бухгалтерии оно же — единственная ось, по которой
# режется полная выгрузка (см. full_load).
PERIOD_FIELD = 'Period'

# Имя переменной в лямбде OData-фильтра по вложенной коллекции записей регистра:
# RecordSet/any(r: r/Period ge ...). См. _Window.filter.
RECORD_SET_FIELD = 'RecordSet'
RECORD_SET_LAMBDA = 'r'
# Начало обёртки лямбды — по нему _and_filters узнаёт фильтры, которые надо сливать.
_RECORD_SET_ANY_PREFIX = f'{RECORD_SET_FIELD}/any({RECORD_SET_LAMBDA}: '

# Сколько времени по монотонным часам может пройти между продлением аренды узла и отправкой
# подтверждения. С запасом меньше LEASE_ROLE_TTL: между ними всего несколько операторов, и любое
# заметное время здесь означает, что процесс замирал (см. Replicator._confirm_package).
CONFIRM_LEASE_BUDGET = 30.0



def _page_too_heavy(exc: BaseException) -> bool:
    """
    Отказ означает «страница тяжела для 1С» — значит лечится уменьшением страницы.

    Три случая. `HTTPError` — сервер приложений не собрал ответ (память, временные файлы).
    `Timeout` на чтении — собирал дольше, чем мы согласны ждать: одна толстая entry на десяток
    мегабайт этого добивается легко. `ResponseTooLargeError` — собрал, но такой, что принимать его
    мы не станем.

    А вот `ConnectionError` о размере не говорит ничего: 1С перезагрузили, сеть моргнула.
    Уменьшать из-за него страницу вредно — потолок размера только опускается и живёт до конца
    процесса, то есть сетевая икота навсегда замедлила бы объект. Сюда же `ConnectTimeout`: он
    одновременно и Timeout, и ConnectionError, но говорит о недоступности, а не о весе.
    """
    if isinstance(exc, requests.ConnectionError):
        return False
    if isinstance(exc, ResponseTooLargeError):
        return True
    if isinstance(exc, requests.Timeout):
        return True
    return isinstance(exc, requests.HTTPError) and not _is_permanent_error(exc)


def _is_permanent_error(exc: BaseException) -> bool:
    """Ошибка, которую ретрай не исправит (см. PERMANENT_HTTP_CODES)."""
    response = getattr(exc, 'response', None)
    status = getattr(response, 'status_code', None)
    return status in PERMANENT_HTTP_CODES


def _database_locked(exc: BaseException) -> bool:
    """Конфигуратор временно запрещает вход. Размер страницы здесь ни при чём."""
    response = getattr(exc, 'response', None)
    if getattr(response, 'status_code', None) != 403:
        return False
    description = extract_error_text(response.text)
    return ('Ошибка разделенного доступа к информационной базе' in description
            and 'База данных заблокирована:' in description)


# Проверка параметров конструктора: ошибка в них иначе всплывает далеко от места, где её
# допустили — 404 от 1С посреди цикла, KeyError в чужом коде, а то и молча неверная работа.
# Проверяем на месте вызова и сообщением говорим, что именно передать.


# Учётные данные в самом адресе: http://user:pass@host/... Держим отдельно от разбора URL —
# по этому же выражению адрес и маскируется для сообщений.
_URL_USERINFO = re.compile(r'^(?P<scheme>[a-zA-Z][\w+.-]*://)(?P<userinfo>[^/@]*@)')


def _hide_userinfo(url: str) -> str:
    """Адрес без учётных данных — для сообщений и логов."""
    return _URL_USERINFO.sub(lambda m: m.group('scheme') + '***@', url)


def _check_odata_url(odata_url) -> str:
    """URL корня OData: http(s)://host/base/odata/standard.odata (без слеша на конце — к нему
    везде дописывается /<ресурс>)."""
    if not isinstance(odata_url, str) or not odata_url.strip():
        raise ValueError("odata_url is required: URL of the 1C OData root, e.g. "
                         "http://host/base/odata/standard.odata")
    url = odata_url.strip().rstrip('/')
    # Показывать адрес в сообщениях можно только замаскированным: пока userinfo не отвергнут,
    # в нём может лежать пароль, а этот же текст уедет в лог и в трейсбек.
    shown = _hide_userinfo(url)
    if not url.startswith(('http://', 'https://')):
        raise ValueError(f"odata_url must start with http:// or https:// (got {shown!r})")
    # Учётные данные в адресе запрещены, а не вычищаются молча. requests их оттуда не убирает:
    # пароль остаётся и в response.url, и в тексте любой ошибки от него, то есть протекал бы в
    # лог каждым сообщением про этот запрос. Маскировать пришлось бы в каждой новой строке лога —
    # проще отклонять такой адрес, тем более что параметр для этого есть.
    if _URL_USERINFO.search(url):
        raise ValueError(f"odata_url must not carry credentials: pass them as "
                         f"odata_auth=(user, password) instead (got {shown!r})")
    if not url.endswith('/odata/standard.odata'):
        # Не ошибка: адрес публикации бывает нестандартным. Но чаще это забытый хвост пути.
        logger.warning("odata_url %s does not end with /odata/standard.odata — is this the OData "
                       "root and not the base URL?", url)
    return url


def _check_odata_auth(odata_auth):
    """(user, password) либо None. Часто передают одну строку или один элемент — с таким requests
    уходит в 1С без авторизации или падает не по делу.

    Само значение в сообщение НЕ попадает — в нём пароль. Ошибка называет только форму: опечатка
    в кортеже иначе уносила бы пароль в трейсбек, в лог контейнера и дальше по всем сборщикам.
    """
    if odata_auth is None:
        return None
    if (isinstance(odata_auth, (tuple, list)) and len(odata_auth) == 2
            and all(isinstance(part, str) for part in odata_auth)):
        return tuple(odata_auth)
    if isinstance(odata_auth, (tuple, list)):
        shape = f'{type(odata_auth).__name__} of {len(odata_auth)} ' \
                f'({", ".join(type(part).__name__ for part in odata_auth)})'
    else:
        shape = type(odata_auth).__name__
    raise ValueError("odata_auth must be a (user, password) tuple of strings, or None for "
                     f"anonymous access (got {shape}; the value is not shown — it holds "
                     f"the password)")


def _warn_if_credentials_go_in_clear(odata_url: str, odata_auth) -> None:
    """
    Basic-авторизация по открытому HTTP: пароль уходит в заголовке каждого запроса, и в сети его
    видит любой наблюдатель. Один раз при старте, предупреждением, а не отказом: публикация 1С по
    http во внутренней сети — обычное дело, и решает это администратор контура, а не библиотека.
    """
    if odata_auth and odata_auth[1] and odata_url.startswith('http://'):
        logger.warning("odata_url is plain http:// and a password is set: Basic auth sends it "
                       "with every request in clear text, readable by anyone on the network. "
                       "Use https:// if the publication has it.")


# Имя плана обмена: идентификатор 1С. \w в Python включает кириллицу, [^\W\d] — буква
# или подчёркивание (то есть \w без цифр).
_EXCHANGE_NAME = re.compile(r'^[^\W\d]\w*$')


def _check_exchange_name(exchange_name) -> str:
    """
    Имя плана обмена так, как оно уходит в URL: ExchangePlan_<имя>. Префикс/точечное имя
    (ПланОбмена.Х, ExchangePlan_Х) снимаем: в URL их дописывает сам ChangeReader.

    Не задано — пустая строка: репликатор собирается без чтения изменений, только под полные
    выгрузки. Полной выгрузке план обмена не нужен (она читает объект прямо из OData), а
    требовать его значило бы заставлять выдумывать план ради разовой загрузки. Чтение изменений
    в таком репликаторе отказывается стартовать — см. Replicator._check_changes_are_configured.
    """
    if exchange_name is None or (isinstance(exchange_name, str) and not exchange_name.strip()):
        return ''
    if not isinstance(exchange_name, str):
        raise ValueError("exchange_name must be the name of the 1C exchange plan "
                         "(as in the configuration, e.g. ДляВитрины), or None for a replicator "
                         "that only runs full loads")
    name = exchange_name.strip()
    for prefix in ('ExchangePlan_', 'ПланОбмена.', 'ExchangePlan.'):
        if name.startswith(prefix):
            logger.warning("exchange_name %r: dropping the %r prefix, the plain plan name is "
                           "expected", exchange_name, prefix)
            name = name[len(prefix):]
    # Белый список, а не перечень запрещённого. Имя уходит в URL внутрь вложенного литерала:
    #   DataExchangePoint='…/ExchangePlan_<имя>(guid'…')'&MessageNo=N
    # Кавычка ломает этот литерал, «&» дописывает свой параметр, «#» отрезает всё после себя —
    # включая MessageNo. Запрещать их поимённо бессмысленно: следующий особый символ снова
    # пройдёт. А имя плана обмена в 1С — обычный идентификатор: буквы (в том числе кириллица),
    # цифры и подчёркивание, не с цифры.
    #
    # Цена пропуска была не «инъекция» (имя задаёт оператор), а молчаливый простой: 1С отвечала
    # 400, цикл считал эту ошибку неустранимой и уходил в получасовую паузу с невнятным текстом.
    if not _EXCHANGE_NAME.match(name):
        raise ValueError(
            f"exchange_name must be a bare 1C identifier — letters, digits and underscores, not "
            f"starting with a digit (got {exchange_name!r})")
    return name


def _check_engine(engine) -> Engine:
    """Готовый Engine, а не строка подключения: пул и опции задаёт вызывающий (см. docstring)."""
    if isinstance(engine, Engine):
        return engine
    if isinstance(engine, str):
        raise ValueError("engine must be a SQLAlchemy Engine, not a connection string: "
                         f"pass create_engine({engine!r})")
    raise ValueError(f"engine must be a SQLAlchemy Engine (got {type(engine).__name__})")


def _check_db_connection(engine: Engine) -> Engine:
    """
    Проверяет, что БД отвечает, — до того, как её тронет первый же компонент (журнал загрузок
    создаёт свою таблицу прямо в конструкторе).

    Смысл в сообщении, а не в проверке: недоступная база даёт полтораста строк трейса сквозь пул
    SQLAlchemy и psycopg2, где полезна ровно одна строка — «хост не резолвится» или «отказано в
    соединении». Для того, кто запускает контейнер, это нечитаемо. Поднимаем ту же ошибку, но с
    коротким текстом и без чужого трейса (`from None`), добавив к ней адрес БД без пароля.

    Проверка одноразовая, на старте: разрыв связи в работающем цикле — дело обычное, его ловит
    run_forever и повторяет с backoff.
    """
    try:
        with engine.connect():
            pass
    except OperationalError as exc:
        # orig — исключение драйвера: у psycopg2 в нём та самая единственная полезная строка.
        reason = str(exc.orig or exc).strip().splitlines()[0] if exc.orig else str(exc)
        url = engine.url.render_as_string(hide_password=True)
        # ConnectionError, а не OperationalError: та печатает себя вместе с SQL-контекстом,
        # которого здесь нет: соединение не удалось открыть.
        raise ConnectionError(f"cannot connect to the database {url}: {reason}") from None
    return engine


def _check_log_retention_days(days) -> int:
    """
    Срок хранения журнала загрузок в сутках. 0 — хранить бессрочно.

    Отрицательное значение молча снесло бы журнал целиком (cutoff уехал бы в будущее), а дробное
    выглядит как попытка задать часы — и то, и другое лучше поймать на старте.
    """
    if isinstance(days, bool) or not isinstance(days, int):
        raise ValueError(f"log_retention_days must be a whole number of days, 0 to keep "
                         f"everything (got {days!r})")
    if days < 0:
        raise ValueError(f"log_retention_days must not be negative (got {days})")
    return days


def _check_full_load_workers(full_load_workers) -> int:
    """Число потоков полной выгрузки: >= 1 (0 остановил бы выгрузку молча)."""
    if isinstance(full_load_workers, bool) or not isinstance(full_load_workers, int):
        raise ValueError(f"full_load_workers must be an int >= 1 (got {full_load_workers!r})")
    if full_load_workers < 1:
        raise ValueError(f"full_load_workers must be >= 1 (got {full_load_workers})")
    return full_load_workers


def _check_automatic_full_load(automatic_full_load) -> bool:
    """Автоматическая постановка на полную выгрузку: только True/False. Строку не принимаем
    намеренно — "False" из окружения истинна, и такая опечатка молча включила бы то, что просили
    выключить."""
    if not isinstance(automatic_full_load, bool):
        raise ValueError("automatic_full_load must be True or False "
                         f"(got {automatic_full_load!r})")
    return automatic_full_load


def _check_metadata_refresh_cycles(cycles) -> int:
    """Интервал обновления $metadata в циклах CDC; 0 отключает плановый опрос."""
    if isinstance(cycles, bool) or not isinstance(cycles, int) or cycles < 0:
        raise ValueError(f'metadata_refresh_cycles must be an int >= 0 (got {cycles!r})')
    return cycles


def _check_batch_size(batch_size):
    """
    Размер страницы: целое больше нуля.

    Ноль зацикливал прогон намертво: `$top=0` возвращает пустую страницу, условие выхода
    `page < page_size` превращается в `0 < 0` — ложь, а смещение растёт на ноль. Объект без оси
    даты крутился так до остановки процесса.
    """
    if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size <= 0:
        raise ValueError(f"batch_size must be a positive integer (got {batch_size!r})")
    return batch_size


def _check_period_bound(value, name: str):
    """
    Граница периода выгрузки: приводит к виду, одинаковому для чтения и для пометки.

    Две беды решаются здесь, и обе вылезают на краю окна.

    Микросекунды. В OData-литерал они не попадают (1С их не принимает), а в SQL-условие области
    пометки граница уходила как есть — то есть прогон читал от 10:30:45, а помечал от
    10:30:45.123456. Усекаем до секунды сразу, в одном месте.

    Часовой пояс. Aware-datetime в литерал уходил без смещения (просто отбрасывалось), а в SQL —
    вместе с ним: те же две разные границы, только разница уже в часах. Догадываться, что имел в
    виду пользователь — отбросить пояс или перевести время, — библиотека не вправе, а даты
    в 1С не содержат часового пояса. Поэтому отказываем явно.
    """
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            raise ValueError(
                f"{name} must be a naive datetime: 1C stores dates without a time zone, and "
                f"keeping the offset would make the read window and the marking window differ "
                f"(got {value!r})")
        return value.replace(microsecond=0)
    return value


def _check_request_timeout(request_timeout):
    """Таймаут requests: число секунд либо (connect, read). None — значение по умолчанию
    (DEFAULT_REQUEST_TIMEOUT). Явный 0/None внутри кортежа — вечное ожидание, это не таймаут."""
    if request_timeout is None:
        return None
    values = request_timeout if isinstance(request_timeout, (tuple, list)) else (request_timeout,)
    # Пара — это ровно два значения. Кортеж из одного мы принимали, а requests его отвергает
    # («Invalid timeout (30,)») — то есть ошибка конфигурации всплывала не при создании
    # репликатора, а при первом запросе, вопреки правилу «конфигурация падает сразу».
    expected = (2,) if isinstance(request_timeout, (tuple, list)) else (1,)
    if (len(values) not in expected
            or not all(isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0
                       for v in values)):
        raise ValueError("request_timeout must be a positive number of seconds or a "
                         f"(connect, read) pair of them (got {request_timeout!r})")
    return tuple(values) if isinstance(request_timeout, (tuple, list)) else request_timeout


def _rows_modified(result) -> int:
    """Сколько строк merge реально изменил. None — save вышел рано (пустой набор, нет метаданных)."""
    if result is None:
        return 0
    return result.inserted_row_count + result.updated_row_count + result.deleted_row_count


def _marked_result(marked: int) -> mergeResult:
    """Результат шага пометки пропавших строк в терминах mergeResult: журнал и сигнал обработчикам
    принимают именно его, а пометка — это ровно то, что dbmerge считает deleted_row_count."""
    return mergeResult(total_row_count=marked, inserted_row_count=0, updated_row_count=0,
                       deleted_row_count=marked, total_time=0.0, temp_insert_time=0.0,
                       insert_time=0.0, update_time=0.0, delete_time=0.0)


def _log_failure(exc: BaseException, message: str, *args) -> None:
    """
    Пишет в лог падение цикла. Для ошибок обмена traceback не нужен: он целиком состоит из
    внутренностей requests и ничего не добавляет к описанию, которое пришло от 1С.

    - HTTPError: описание уже выведено raise_for_status строкой выше, не дублируем;
    - прочие ошибки requests (таймаут, обрыв): traceback не нужен, но текст выводим — его нигде нет;
    - OperationalError от БД (упала, перезапустилась, кончились соединения): то же самое, полезна
      строка драйвера, а не сто строк внутренностей SQLAlchemy;
    - остальное: это уже похоже на ошибку в коде, traceback оставляем.
    """
    if isinstance(exc, requests.HTTPError):
        logger.error(message, *args)
    elif isinstance(exc, requests.RequestException):
        logger.error(f'{message}: %s', *args, exc)
    elif isinstance(exc, OperationalError):
        logger.error(f'{message}: %s', *args, str(exc.orig or exc).strip().splitlines()[0])
    else:
        logger.exception(message, *args)


def _load_mode_tag(mode: str):
    """
    Помечает режимом загрузки все сообщения лога onecdc, выданные внутри метода: полная выгрузка
    идёт фоновыми потоками параллельно с чтением изменений, и в общем логе иначе не разобрать, к
    чему относится строка. Декоратором, а не блоком with — чтобы не заворачивать тело целиком.
    """
    def decorator(method):
        @functools.wraps(method)
        def wrapper(self, *args, **kwargs):
            with load_mode(mode):
                return method(self, *args, **kwargs)
        return wrapper
    return decorator


def _and_filters(*parts: str | None) -> str | None:
    """
    Склейка OData-фрагментов `$filter` по AND; None и пустые пропускаются.

    Два `RecordSet/any(...)` через AND сводятся в ОДНУ лямбду. Так приходится потому, что
    платформа двух лямбд не принимает (измерено на живой демобазе бухгалтерии 20.10.2026: одна
    лямбда — 200, две через `and` — 500, оба условия внутри одной — 200). Сюда попадают окно
    обхода и период, заданный вызывающим: у регистра в режиме набора записей оба оборачиваются
    лямбдой каждый сам по себе, потому что каждый бывает и единственным фильтром.

    Слияние заодно единственно верное по смыслу: `any(A and B)` — «в наборе есть запись,
    удовлетворяющая обоим условиям», тогда как два `any` означали бы «есть запись под A и есть
    запись под B», то есть, возможно, разные записи.
    """
    clauses = [part for part in parts if part]
    if not clauses:
        return None
    wrapped = [c for c in clauses
               if c.startswith(_RECORD_SET_ANY_PREFIX) and c.endswith(')')]
    if len(wrapped) > 1:
        inner = " and ".join(c[len(_RECORD_SET_ANY_PREFIX):-1] for c in wrapped)
        merged = f'{_RECORD_SET_ANY_PREFIX}{inner})'
        # Место первой лямбды сохраняем: порядок условий в адресе остаётся предсказуемым.
        at = clauses.index(wrapped[0])
        clauses = [c for c in clauses if c not in wrapped]
        clauses.insert(at, merged)
    return " and ".join(clauses)


class _Window:
    """
    Окно периода [start, end) полной выгрузки: за него отвечает один $filter, внутри окна страницы
    берутся обычным способом. Границы — полные datetime, без округления до суток: и `Дата`
    документа, и `Период` записи регистра хранят время, и обрезав его до полуночи мы получили бы
    либо дыру, либо перечитывание.

    Любая граница может быть None — это «до бесконечности» в соответствующую сторону:

    - end=None у самого свежего окна: документ, созданный уже во время прогона, попадает в него, а
      не остаётся за краем. Туда же попадает и дата в будущем — редкость, но своё окно у неё есть;
    - start=None у хвостового окна: им добирается вся оставшаяся история одним сплошным $skip,
      когда границу снизу спросить не у кого (см. FULL_LOAD_EMPTY_WINDOWS_TO_STOP).

    Окна строятся строго встык (end одного = start следующего), поэтому пропустить между ними
    ничего нельзя, чем бы ни было время в самих датах.

    record_set=True — регистр, подчинённый регистратору. У него entry — это набор записей
    регистратора, и поля `Period` на верхнем уровне нет: она лежит внутри вложенной
    коллекции RecordSet. Поэтому фильтр строится через лямбду `RecordSet/any(r: r/Period ...)`, а
    не плоским сравнением — плоское 1С отвергает с 400 «Сегмент пути Period не найден!».
    Набор при этом отбирается целиком, если в окно попала хоть одна его запись, — что как раз и
    нужно: страница обязана содержать набор целиком, иначе scoped-удаление снесёт его остаток.
    """

    def __init__(self, date_field: str, start: datetime | None, end: datetime | None, *,
                 record_set: bool = False):
        self.date_field = date_field
        self.start = start
        self.end = end
        self.record_set = record_set

    @property
    def filter(self) -> str | None:
        """OData $filter окна; None у окна без обеих границ (весь объект — фильтровать нечего)."""
        field = (f'{RECORD_SET_LAMBDA}/{self.date_field}' if self.record_set else self.date_field)
        clauses = []
        if self.start is not None:
            clauses.append(f"{field} ge {Replicator._odata_datetime(self.start)}")
        if self.end is not None:
            clauses.append(f"{field} lt {Replicator._odata_datetime(self.end)}")
        if not clauses:
            return None
        expression = " and ".join(clauses)
        if not self.record_set:
            return expression
        return f"{RECORD_SET_FIELD}/any({RECORD_SET_LAMBDA}: {expression})"

    @property
    def title(self) -> str:
        """Окно для лога. Время показываем всегда: границы редко приходятся на полночь, и без него
        два соседних окна выглядели бы одинаково."""
        fmt = '%Y-%m-%d %H:%M:%S'
        left = f"{self.start:{fmt}}" if self.start is not None else '-inf'
        right = f"{self.end:{fmt}}" if self.end is not None else '+inf'
        return f"[{left} .. {right})"


def _selection_title(date_from, date_to) -> str:
    """
    Подпись выборки прогона для лога. Границы показываем как их задал вызывающий (date, datetime
    или строка) — переводить их в свой формат значило бы показывать не то, что человек написал.

    Скобки квадратные с обеих сторон, и это не опечатка: границы прогона включительны
    (см. _build_date_filter), тогда как окно обхода полуоткрыто и подписывается `[.. )`
    (см. _Window.title). По скобке в логе видно, чья это выборка.
    """
    if date_from is None and date_to is None:
        return 'the whole object'
    return f"[{date_from if date_from is not None else '-inf'} .. " \
           f"{date_to if date_to is not None else '+inf'}]"


class FullLoadBusy(Exception):
    """
    Объект уже выгружает кто-то другой — живой захват держит другой процесс или другой поток.

    Не сбой, а нормальный исход: полная выгрузка самая дорогая операция для 1С, и делать её
    дважды незачем. Отдельный тип нужен тем, кто ведёт учёт прогонов (фоновый поток, расписание):
    им нельзя отметить объект выгруженным, не выгрузив его, а по ответу `0` этот случай от
    «выгрузили, расхождений нет» не отличить.

    Args:
        object_full_name: Полное имя занятого объекта 1С.
    """

    def __init__(self, object_full_name: str):
        super().__init__(f'{object_full_name}: full load is already running elsewhere')
        self.object_full_name = object_full_name


class FullLoadStopped(Exception):
    """
    Полную выгрузку прервали остановкой процесса.

    Отдельный тип, потому что это не сбой: заказ выгрузки остаётся, объект НЕ отмечается
    выгруженным, и после перезапуска прогон начнётся заново. Прочитанные страницы при этом не
    пропадают — данные записаны, а выгрузка идемпотентна; повторно тратится только время на их
    перечитывание. Запоминать прогресс было бы отдельным механизмом с состоянием в БД.
    """


@dataclass
class _LoadRun:
    name: str
    log_id: int
    partial: bool
    processed: set[str] = field(default_factory=set)
    recovery_at: datetime | None = None
    records: int = 0
    skipped_entries: int = 0
    incomplete_keys: bool = False
    marking_performed: bool = False
    first_error: str | None = None


class Replicator:
    """
    Читать изменения 1С и выполнять полные выгрузки через OData.

    Конструктор проверяет параметры, подключается к БД и готовит служебные таблицы.
    К 1С он ещё не обращается: метаданные загружаются при первом чтении или запросе списка
    объектов. Ошибки одиночных вызовов передаются вызывающему; run_forever записывает ошибки
    цикла в журнал и повторяет попытки с увеличенной паузой.

    Используйте `with` или вызовите `close()` после работы. Примеры — в README_API.md.

    Args:
        odata_url: Корневой URL OData-публикации 1С (обычно оканчивается на `/odata/standard.odata`).
        odata_auth: Пара (пользователь, пароль); `None` — без аутентификации.
        engine: Готовый SQLAlchemy Engine для целевой БД. Приложение настраивает пул
            и распоряжается движком; репликатор его не закрывает.
        exchange_name: Имя плана обмена в 1С без префикса `ExchangePlan_`.
            Без него доступны полные выгрузки, но не цикл CDC.
        queue_guid: `Ref_Key` принимающего узла плана обмена. Если план задан без узла,
            при попытке чтения CDC репликатор выводит доступные узлы и сообщает об ошибке.
        db_schema: Схема таблиц данных и служебных таблиц; `None` — схема БД по умолчанию.
        db_temp_schema: Схема рабочих таблиц ключей полной выгрузки; `None` — схема данных.
            Не задаёт схему временных таблиц dbmerge.
        request_timeout: HTTP-таймаут в секундах: одно число или пара (соединение, чтение).
            `None` — (60, 900). Для подтверждения пакета отдельно применяется (30, 30).
        full_load_workers: Размер пула фоновых полных выгрузок в `run_forever`, не меньше 1.
        log_retention_days: Срок хранения журнала загрузок в днях; `0` отключает автоочистку.
        automatic_full_load: Автоматически назначать полную выгрузку новым объектам из CDC,
            при добавлении поля в потоке изменений и при смене типа поля.
            `False` не отключает уже назначенные и ручные выгрузки.
        max_response_bytes: Предел размера одного ответа с данными 1С в байтах
            (по умолчанию 512 МиБ); `None` снимает ограничение.
        tracker: Открытый внешний `dbmerge.MergeTracker` для отслеживания записей.
            Внешний журнал закрывает приложение. При `None` репликатор создаёт собственный
            журнал в `db_schema` и закрывает его в `close()`.
        metadata_refresh_cycles: Через сколько прочитанных пакетов CDC перечитывать $metadata.
            Пустые ответы считаются; `0` отключает только плановое обновление.
    """

    def __init__(self, odata_url: str, odata_auth: tuple[str, str] | None,
                 engine: Engine,
                 exchange_name: str | None = None, queue_guid: str | None = None,
                 db_schema: str | None = None,
                 db_temp_schema: str | None = None,
                 request_timeout: float | None = None,
                 full_load_workers: int = 2,
                 log_retention_days: int = DEFAULT_LOG_RETENTION_DAYS,
                 automatic_full_load: bool = True,
                 max_response_bytes: int | None = MAX_RESPONSE_BYTES,
                 tracker: MergeTracker | None = None,
                 metadata_refresh_cycles: int = 30):
        # Включаем вывод логов, если приложение не настроило логирование само.
        _ensure_handler()
        # Перехват SIGTERM/SIGINT ставим здесь, а не при запуске цикла: run_forever типовая точка
        # входа отправляет в пул потоков, а из рабочего потока перехват поставить нельзя (см.
        # stop_signal). Конструктор же вызывается из главного.
        install_signal_handlers(quiet=False)

        # Параметры проверяем здесь, а не по месту использования: неверный адрес или не тот guid
        # иначе оборачиваются ошибкой 1С посреди первого цикла, где уже не видно, что не так.
        self._metadata_refresh_cycles = _check_metadata_refresh_cycles(metadata_refresh_cycles)
        self._cycles_since_metadata_refresh = 0
        self.engine = _check_engine(engine)
        self.db_schema = _check_db_schema(db_schema)
        if tracker is not None:
            if not isinstance(tracker, MergeTracker):
                raise ValueError('tracker must be an open MergeTracker or None')
            if tracker._closing or tracker._closed.is_set():
                raise ValueError('tracker must be an open MergeTracker')
        # Куда класть одноразовые таблицы ключей полной выгрузки (см. full_load_keys). Не задана —
        # туда же, где данные. Отдельная схема удобна тем, что в ней по определению нет ничего
        # ценного: таблицу, оставшуюся после падения процесса, там видно и не жалко удалить.
        #
        # Промежуточная таблица merge сюда больше не относится: dbmerge на PostgreSQL заводит её
        # настоящей TEMPORARY, в сессионной схеме, и переданную схему обнуляет сам. Наша таблица
        # ключей так не может — её пишут страницы из разных соединений пула, а читает конец
        # прогона, тогда как TEMPORARY видна только своей сессии.
        self.db_temp_schema = _check_db_schema(db_temp_schema)
        self._odata_url = _check_odata_url(odata_url)
        self._exchange_name = _check_exchange_name(exchange_name)
        # Ярлык для журнала загрузок и имени владельца в служебных таблицах. Без плана обмена
        # это «full-load»: пустая строка там выглядела бы потерянным значением, а не решением.
        self._owner_label = self._exchange_name or 'full-load'
        self._queue_guid = check_queue_guid(queue_guid)
        # odata_auth — кортеж (user, password) либо None, как в ридерах (передаётся им как есть).
        self._odata_auth = _check_odata_auth(odata_auth)
        _warn_if_credentials_go_in_clear(self._odata_url, self._odata_auth)
        # None → таймаут не задан явно: ридеры подставят DEFAULT_REQUEST_TIMEOUT (metadata_reader).
        self._request_timeout = _check_request_timeout(request_timeout)
        _check_db_connection(self.engine)

        # Компоненты создаются сразу и обращаются к БД. MetadataReader пока остаётся пустым:
        # метаданные подгрузятся лениво при первом run_once. MetadataReader получает engine —
        # он же ведёт реестр объектов onecdc_metadata_objects (состояние полной выгрузки).
        # Маппер имён создаётся первым и дальше передаётся как есть: он ведёт реестр заявок
        # onecdc_name_claims, и второй экземпляр рядом только зря читал бы ту же таблицу
        # (см. name_mapper — почему имя закрепляется в БД, а не вычисляется).
        # Отметки merge действующих таблиц — в timestamptz. На старте, до первой записи: тип
        # колонки менять под работающим merge нечестно, а дешевле момента не будет (проверка
        # стоит единицы миллисекунд и от объёма данных не зависит, см. align_merge_timestamps).
        align_merge_timestamps(self.engine, self.db_schema)
        self.name_mapper = NameMapper(self.engine, self.db_schema)
        self.metadata = MetadataReader(self._odata_url, odata_auth=self._odata_auth,
                                       request_timeout=self._request_timeout,
                                       engine=self.engine, schema=self.db_schema,
                                       temp_schema=self.db_temp_schema,
                                       name_mapper=self.name_mapper)

        # Фоновая полная выгрузка: пул потоков.
        self._full_load_workers = _check_full_load_workers(full_load_workers)
        # Ставить ли новые объекты на полную выгрузку самому (см. _require_full_load_for_new_objects).
        # False отключает автоматическое назначение; выгрузку можно назначить вручную (флаг
        # full_load_is_required в onecdc_metadata_objects), расписанием FullLoadCron или регистрацией
        # на стороне 1С. Исполнителем выгрузки репликатор остаётся в любом случае — помеченный
        # объект фоновые потоки возьмут и с False.
        self._automatic_full_load = _check_automatic_full_load(automatic_full_load)
        self.metadata.on_types_changed = self._queue_metadata_type_changes
        self._warned_unloaded_objects: set[str] = set()
        # Размер страницы, который 1С реально осилила по этому объекту (см. FULL_LOAD_MIN_BATCH).
        # Пишет только поток самой выгрузки, а он на объект один (захват не пускает второго).
        self._full_load_page_size: dict[str, int] = {}
        # Потолок размера страницы по объекту: ставится отказом 1С и только опускается. Нужен
        # потому, что подбор по весу ответа (_next_page_size) причину отказа не видит и вернул бы
        # размер обратно — см. _load_pages.
        self._full_load_page_limit: dict[str, int] = {}
        # Захват объекта под выгрузку (см. full_load_claim): не пускает второго ни в этом процессе,
        # ни в чужом. Репликатор и расписание могут быть подняты в разных контейнерах, поэтому
        # заслон только один и только в БД — множество в памяти их бы не развело.
        # Отдельный пул под отметки живости: иначе страницы выгрузки разбирают соединения,
        # потоку отметки не достаётся, и живой процесс теряет аренду или захват (см.
        # lease_engine). Пул один на адрес БД — им пользуются и аренды, и оба реестра.
        self._lease_engine = lease_engine(self.engine)
        self._full_load_claim = FullLoadClaim(
            engine, lambda: self.metadata.objects_table,
            owner=instance_owner(self._owner_label),
            heartbeat_engine=self._lease_engine)
        # {объект: сколько циклов подряд не разбирается} — см. _package_is_blocked.
        self._parse_failures: dict[str, int] = {}
        self._pending_new_objects: dict[str, int] = {}
        self._pending_restored = False
        # Потолок размера ответа 1С (см. MAX_RESPONSE_BYTES). None — без ограничения.
        self._max_response_bytes = max_response_bytes
        # Объекты, уже стоящие в очереди фоновых выгрузок этого процесса, и паузы после неудач
        # (см. _dispatch_full_loads, FULL_LOAD_RETRY_DELAY).
        self._full_load_queued: set[str] = set()
        self._full_load_retry_at: dict[str, float] = {}
        self._full_load_delay: dict[str, float] = {}

        self.changes = ChangeReader(self._odata_url, self._exchange_name, self._queue_guid,
                                    self.metadata, odata_auth=self._odata_auth,
                                    request_timeout=self._request_timeout,
                                    max_response_bytes=self._max_response_bytes)
        # lease_guard вшивает «объект всё ещё наш» прямо в условие записи снимка. Проверять до
        # записи здесь мало: страница пишется минутами, и проверка успевает устареть — а условие
        # внутри оператора проверяет СУБД в момент записи (см. DBWriter._still_ours).
        # Один контекст на весь обход, включая все окна и повторные чтения, не на поток пула.
        self._load_run = ContextVar('onecdc_load_run', default=None)
        self.writer = DBWriter(engine=self.engine, name_mapper=self.name_mapper,
                               schema=self.db_schema, temp_schema=self.db_temp_schema,
                               lease_guard=self._full_load_lease_guard,
                               before_schema_change=self._before_schema_change,
                               type_change_log_level=(logging.INFO if self._automatic_full_load
                                                      else logging.WARNING),
                               tracker=tracker)
        # Лог загрузки (строка на объект) пишет оркестратор: только здесь есть контекст обмена
        # (exchange_name/message_no), а writer универсален и может делать и полную перевыгрузку.
        self.onecdc_replicator_log = ReplicatorLog(
            self.engine, self.db_schema,
            retention_days=_check_log_retention_days(log_retention_days))

        # Аренда узла обмена: читать изменения одного узла вправе ровно один процесс. Без неё
        # два репликатора читают и подтверждают параллельно, а подтверждение удаляет регистрации
        # изменений в самой 1С — вернуть их нечем (витрину-то всегда можно пересобрать).
        # Таблицу создаём сразу и безусловно: захват — это UPDATE, и по отсутствующей строке он
        # дал бы «занято», а отсутствие таблицы пришлось бы трактовать как «можно всем».
        self._nodes_table = exchange_nodes_table(MetaData(), self.db_schema)
        create_table_if_absent(self.engine, self._nodes_table)
        self._node_lease = Lease(self._lease_engine, lambda: self._nodes_table,
                                 instance_owner(self._owner_label), subject='exchange-node',
                                 key_field=NODE_KEY_FIELD, owner_field=NODE_OWNER_FIELD,
                                 heartbeat_field=NODE_HEARTBEAT_FIELD)
        # Строку узла заводим, только когда узел задан: иначе репликатор «только для выгрузок»
        # оставлял в onecdc_exchange_nodes строку с пустым ключом и выдуманным планом обмена.
        if self._queue_guid:
            self._node_lease.ensure_row(self._queue_guid, exchange_name=self._exchange_name)
        # Кого мы уже сообщили как владельца узла: лог пишется только на переходах, иначе
        # процесс, которому узел не достался, засыпал бы лог одинаковой строкой каждый цикл.
        self._node_holder_logged: str | None = None
        # Держит ли аренду узла внешний цикл (run_forever). Одиночный run_once отпускает её сам.
        self._keep_node_lease = False
        # Действующий StopSignal текущего run_forever — через него цикл останавливают снаружи,
        # когда он крутится не в главном потоке и своего перехвата сигналов не имеет.
        self._stop_signal: "StopSignal | None" = None

        # Создаём собственный tracker только после подготовки остальных компонентов:
        # ошибка их конструктора не должна оставить открытый принадлежащий нам журнал.
        # Схема внешнего tracker независима от схемы данных и служебных таблиц onecdc.
        self._owns_tracker = tracker is None
        self.tracker = (MergeTracker(self.engine, schema=self.db_schema)
                        if tracker is None else tracker)
        self.writer.tracker = self.tracker


    @_load_mode_tag(LOAD_MODE_CHANGES)
    def _check_changes_are_configured(self) -> None:
        """
        Чтение изменений требует плана обмена — в отличие от полной выгрузки, которая читает
        объект прямо из OData.

        Репликатор собирают и только под выгрузки: расписанием, разовым скриптом или своим
        кодом. Такому плана обмена взять негде, и выдумывать его ради конструктора он не должен.
        Но и молча крутить цикл, которому нечего читать, нельзя — отсюда отказ здесь, а не в
        конструкторе.
        """
        if not self._exchange_name:
            raise ValueError(
                "this Replicator was built without an exchange plan and can only run full loads: "
                "pass exchange_name=... (and queue_guid=...) to read changes")

    def run_once(self, notify_changes: bool = True) -> None:
        """
        Выполнить один цикл: метаданные, чтение пакета, сохранение, подтверждение.

        Узел захватывается до чтения. Если им владеет другой процесс, вызов пропускается.
        Самостоятельный вызов освобождает аренду в конце; внутри run_forever она сохраняется
        между итерациями. Метаданные загружаются при необходимости и обновляются по счётчику
        прочитанных циклов этого экземпляра.

        Ошибка сохранения прерывает вызов без подтверждения. Неподдерживаемые классы и объекты,
        исчерпавшие PARSE_FAILURE_LIMIT попыток разбора, могут быть пропущены с CHANGES LOST.
        Пустой пакет не подтверждается.

        Фоновые полные выгрузки здесь не запускаются: их очередь обслуживает run_forever.

        Args:
            notify_changes: Подтверждать успешно обработанный непустой пакет в 1С.
                При `False` запись в БД и назначение полной выгрузки сохраняются.
        """
        self._check_changes_are_configured()
        # Узел обмена берём перед чтением, а не перед подтверждением. Проверки перед
        # подтверждением мало: вред наносит уже сам SelectChanges второго процесса — он помечает
        # свежие изменения номером сообщения, который потом удалит первый своим подтверждением.
        # Захват должен закрывать цикл целиком.
        if not self._claim_node():
            return
        try:
            self._run_once_claimed(notify_changes)
        finally:
            # Внутри run_forever аренда живёт через все циклы: отпускать её каждую минуту значило
            # бы устраивать новую гонку на ровном месте, а читатель мигал бы между процессами.
            #
            # А вот одиночный run_once обязан отпустить. Он задуман как самостоятельный режим (в
            # том числе по расписанию снаружи), и процесс после него завершается. Оставь мы узел
            # захваченным — следующий запуск через минуту не смог бы его взять и молча ничего бы
            # не сделал, и так все 15 минут TTL.
            if not self._keep_node_lease:
                self._node_lease.release(self._queue_guid)

    def _claim_node(self) -> bool:
        """Захватывает узел обмена. False — читает кто-то другой, цикл пропускаем."""
        if self._node_lease.acquire(self._queue_guid):
            if self._node_holder_logged is not None:
                logger.info("Exchange node %s is ours now, reading changes", self._queue_guid)
                self._node_holder_logged = None
            return True
        holder = self._node_lease.live_owners().get(self._queue_guid, '?')
        if self._node_holder_logged != holder:
            # Только на переходе: иначе процесс, которому узел не достался, писал бы эту строку
            # каждый цикл, и лог стал бы нечитаемым.
            logger.info("Exchange node %s is being read by %s, skipping this cycle",
                        self._queue_guid, holder)
            self._node_holder_logged = holder
        return False

    def _run_once_claimed(self, notify_changes: bool) -> None:
        """Тело цикла под захваченным узлом обмена (см. run_once)."""
        refresh_cycles = self._metadata_refresh_cycles
        refresh_due = refresh_cycles > 0 and self._cycles_since_metadata_refresh >= refresh_cycles
        if not self.metadata.is_loaded or refresh_due:
            if refresh_due:
                logger.info('Refreshing 1C metadata after %s CDC cycles', self._cycles_since_metadata_refresh)
            try:
                self.metadata.get_metadata()
            except Exception as exc:
                if not self.metadata.is_loaded:
                    raise
                _log_failure(exc, 'Scheduled metadata refresh failed; continuing CDC with the last snapshot')
            else:
                self._cycles_since_metadata_refresh = 0
        if self._automatic_full_load and not self._pending_restored and self.metadata.objects_table is not None:
            self._pending_new_objects.update(self.metadata.pending_cdc_objects())
            self._pending_restored = True
            self._require_full_load_for_new_objects()
        # Время пакета считаем от чтения из 1С и до конца всех merge; обновление $metadata отдельно.
        started = time.monotonic()
        self.changes.read_changes()
        # Узел могли перехватить, пока 1С формировала пакет (а он бывает на десятки мегабайт).
        # Бросить работу здесь безопасно: набор перехватившего включает наш — он прочитает
        # то же самое и сохранит сам (см. DESIGN.md «Как 1С отдаёт изменения»). Проверка не ради
        # корректности — её обеспечивает заслон перед подтверждением, — а чтобы не тратить минуты
        # на merge, который параллельно делает законный владелец, и не сталкиваться с ним на
        # уникальном ключе.
        if not self._node_lease.still_mine(self._queue_guid):
            logger.warning("Exchange node %s was taken over while the package was being read — "
                           "dropping this cycle, the package will come again", self._queue_guid)
            return
        if refresh_cycles:
            self._cycles_since_metadata_refresh += 1
        self._save_changes()
        logger.info("Changes package %s processed in %s: %s rows",
                    self.changes.message_no, format_duration(time.monotonic() - started),
                    self.changes.rows_read())
        # Новые объекты пакета — в очередь на полную выгрузку. Отключается параметром
        # automatic_full_load: тогда репликатор только читает изменения, а выгрузку ставят руками
        # (флаг full_load_is_required) или расписанием.
        owners = {name for name, batch in (*self.changes.items(), *self.changes.deletions.items())
                  if not batch.metadata_obj.is_table_part and name not in self._warned_unloaded_objects}
        if owners and self._automatic_full_load and self.metadata.objects_table is not None:
            self.metadata.remember_cdc_objects(owners, self.changes.message_no)
        for name in owners:
            self._pending_new_objects.setdefault(name, self.changes.message_no)
        
        # Считаем и entry, и deleted-entry, а не только разобранные объекты. Раньше условием
        # было len(self.changes) > 0, и пакет из одних неподдерживаемых классов (константы,
        # регистры расчёта — их кладёт в очередь в том числе дроссель) не подтверждался: тот же
        # SelectChanges каждые 60 секунд, очередь забита, репликация всего плана стоит, а в логе
        # только сообщение о пропуске.
        #
        # Это строго хуже смешанного пакета, где те же изменения теряются, но остальное едет.
        # Сохранить их мы всё равно не можем ни в том, ни в другом случае — значит остановка
        # ничего не спасает, а стоит всего плана. Политика одна: пакет прочитан — пакет
        # подтверждён, а о потере кричит ERROR из read_data_entries.
        if notify_changes and self.changes.entries_read > 0:
            if not self._package_is_blocked():
                self._confirm_package()
        else:
            logger.debug("No changes — skipping confirmation")
        self._require_full_load_for_new_objects()

    def _package_is_blocked(self) -> bool:
        """
        Есть ли в пакете объект, который не разобрался и ещё не исчерпал попытки. True — пакет не
        подтверждаем, он придёт снова.

        Зачем попытки, а не мгновенный пропуск. Причина неразбора бывает временной: метаданные
        ещё не перечитались, объект вот-вот опубликуют в составе OData. Пропустить с первого раза
        значило бы потерять изменения, которые прошли бы на следующем цикле.

        Зачем попытки кончаются. Причина бывает и навсегда — табличная часть, чей `_RowType` не
        включён в состав OData, не появится сама. До этого механизма такой объект останавливал
        репликацию всего плана обмена: пакет не подтверждался, тот же SelectChanges уходил каждый
        цикл, очередь копилась, а backoff разводил ошибку в логе до одной строки в полчаса — то
        есть устойчивость цикла маскировала проблему.

        Считаем в памяти процесса, а не в БД. run_forever крутится в одном процессе, так что
        счётчик переживает все его циклы; а перезапуск — законный повод дать объекту свежий шанс,
        и обычно именно перезапуском чинят причину.

        Успешный разбор счётчик обнуляет: объект, починившийся сам, не должен нести груз прошлых
        неудач.
        """
        failed = self.changes.failed_objects
        # Сбрасываем счётчик только тем, кто разобрался полностью. Объект попадает в changes
        # раньше, чем разбор доходит до его табличных частей, поэтому упавший на части владелец
        # числится и там, и там — и сброс по одному лишь присутствию в changes обнулял бы счётчик
        # каждый цикл. Попытки не кончались бы никогда, то есть механизм не работал бы.
        for object_name in self.changes.keys() | self.changes.deletions.keys():
            if object_name not in failed:
                self._parse_failures.pop(object_name, None)

        if not failed:
            return False

        retryable = {}
        for object_name, reason in failed.items():
            self._parse_failures[object_name] = self._parse_failures.get(object_name, 0) + 1
            if self._parse_failures[object_name] < PARSE_FAILURE_LIMIT:
                retryable[object_name] = (self._parse_failures[object_name], reason)

        if retryable:
            logger.warning(
                "Package %s is NOT confirmed: %s could not be parsed — %s. It will be read again; "
                "after %s attempts the package is confirmed without them",
                self.changes.message_no, 'objects' if len(retryable) > 1 else 'an object',
                '; '.join(f'{name} (attempt {n} of {PARSE_FAILURE_LIMIT}): {reason}'
                          for name, (n, reason) in retryable.items()),
                PARSE_FAILURE_LIMIT)
            return True

        logger.error(
            "CHANGES LOST: %s could not be parsed %s times in a row and the package is confirmed "
            "without them — %s. 1C will not send these changes again; a full load of the affected "
            "objects is the only way back. Fix the cause (most often a table part whose _RowType "
            "is not published in the OData interface) and reload them",
            ', '.join(failed), PARSE_FAILURE_LIMIT,
            '; '.join(f'{name}: {reason}' for name, reason in failed.items()))
        for object_name in failed:
            self._parse_failures.pop(object_name, None)
        return False

    def _confirm_package(self) -> None:
        """
        Подтверждает пакет — единственное необратимое действие цикла: 1С удаляет по нему
        регистрации изменений, и вернуть их нечем.

        Три заслона, и каждый закрывает свой путь.

        1. Проверка аренды с продлением. Потеряли узел, пока считали пакет, — не подтверждаем:
           пакет придёт снова, потерь нет. Тот, кто перехватил узел, прочитает его целиком —
           его набор включает наш (проверено на реальной 1С, см. DESIGN.md «Как 1С отдаёт
           изменения»), поэтому бросить работу здесь безопасно в любой момент.

        2. Проверка по монотонным часам прямо перед отправкой. Продление говорит «аренда наша ещё
           LEASE_ROLE_TTL секунд», но если мы замерли между продлением и отправкой, отправим уже
           после её истечения. Собственные часы это ловят, и им для этого не нужны ни сеть, ни БД
           — то есть они не отказывают по тем же причинам, что и отметка живости.

        3. Проверка после подтверждения. Предотвратить уже поздно, но потеря перестаёт быть
           молчаливой: в логе ERROR, в журнале след. Автоматически при этом ничего не
           перевыгружаем — потеря аренды НЕ означает потери данных: перехвативший почти наверняка
           сохранил всё сам, и часы работы 1С по такому подозрению несоразмерны.
        """
        # Отсчёт стартует ДО продления, а не после: замереть можно и между коммитом продления в
        # БД и возвратом из still_mine, и этот кусок бюджет обязан покрывать.
        started_at = time.monotonic()
        if not self._node_lease.still_mine(self._queue_guid):
            logger.warning("Exchange node %s was taken over while the package was being saved — "
                           "not confirming it, the package will come again", self._queue_guid)
            return

        elapsed = time.monotonic() - started_at
        if elapsed > CONFIRM_LEASE_BUDGET:
            logger.error("Exchange node %s: %.0fs passed between renewing the lease and "
                         "confirming the package — not confirming it, the package will come again",
                         self._queue_guid, elapsed)
            return

        self.changes.notify_changes_received()

        if not self._node_lease.still_mine(self._queue_guid):
            logger.error(
                "Exchange node %s was taken over while package %s was being confirmed. The "
                "confirmation may have removed change registrations this process never received. "
                "Check whether the other reader is alive: if it is, it has the data; if it is "
                "not, run a full load of the exchange plan objects",
                self._queue_guid, self.changes.message_no)


    def _require_full_load_for_new_objects(self) -> None:
        """
        Объект пришёл в пакете → он в плане обмена. Если ни разу не выгружался целиком, помечаем
        на полную выгрузку (выполнит фоновый поток в run_forever).

        Табличные части пропускаем: они догружаются вместе с владельцем при его full_load,
        поступая вложенными в его entry. Отдельная сущность в OData у них есть, но грузить их
        ею незачем и дороже — страница владельца приносит его табличные части целиком.
        """
        groups: dict[int, set[str]] = {}
        for name, message_no in self._pending_new_objects.items():
            groups.setdefault(message_no, set()).add(name)
        for message_no, names in groups.items():
            reason = f'object from SelectChanges package {message_no} has never been fully loaded'
            deferred: set[str] = set()
            try:
                new = self.metadata.request_new_objects(
                    names, reason=reason, enabled=self._automatic_full_load, deferred=deferred)
            except Exception as exc:
                _log_failure(exc, 'Cannot schedule full loads for CDC package %s; will retry', message_no)
                continue
            if deferred:
                logger.error('Cannot schedule full loads for %s: missing registry entries; will retry',
                             ', '.join(sorted(deferred)))
            for name in names - deferred:
                self._pending_new_objects.pop(name, None)
            for name in sorted(new):
                self._log_automatic_full_load(name, reason)
                if not self._automatic_full_load:
                    self._warned_unloaded_objects.add(name)


    def _save_changes(self) -> None:
        """
        Сохраняет объекты пакета по одному, записывая лог загрузки на каждый объект
        (onecdc_replicator_log). finish() — только после успешного save: упавший объект остаётся с
        finished_at=NULL. Лог здесь, а не в DBWriter,
        потому что только тут есть контекст обмена (exchange_name/message_no).

        Порядок сохранения — справочники → документы → регистры (save_order_key): документы ссылаются
        на справочники, регистры — на документы, поэтому родителей пишем раньше. Внутри группы
        исходный порядок пакета (сортировка стабильна).
        """
        # Объекты, по которым прямо сейчас идёт снимок. Один запрос на пакет: пока снимок в
        # полёте, его страницы могут быть старше наших данных, и no-op пакет обязан оставить
        # след (см. DBWriter.save, always_touch).
        claimed = self._full_load_claim.live_claims()
        batches = [*self.changes.items(), *self.changes.deletions.items()]
        for object_name, data_object in sorted(batches,
                                               key=lambda kv: save_order_key(kv[0])):
            log_id = None
            try:
                log_id = self.onecdc_replicator_log.start(
                    self.changes.exchange_name, object_name, self.changes.message_no, LOAD_TYPE_CHANGES)
            except Exception as exc:
                _log_failure(exc, 'Cannot start CDC journal for %s (package %s)',
                             object_name, self.changes.message_no)
            try:
                result = self.writer.save(
                    object_name, data_object,
                    always_touch=self._under_full_load(object_name, claimed))
            except Exception as exc:
                if log_id is not None:
                    self.onecdc_replicator_log.failed(log_id, exc)
                raise
            if log_id is not None:
                try:
                    self.onecdc_replicator_log.write_result(log_id, result, finish=True)
                except Exception as exc:
                    _log_failure(exc, 'Cannot finish CDC journal for %s (package %s); data saved',
                                 object_name, self.changes.message_no)
                    self.onecdc_replicator_log.failed(log_id, exc)

    def _under_full_load(self, object_name: str, claimed: set[str]) -> bool:
        """
        Идёт ли сейчас полная выгрузка этого объекта — с точки зрения записи изменений.

        Табличная часть наследует захват владельца: своего захвата у неё нет, а страница снимка
        пишет её вместе с владельцем и той же записью. Без этого ТЧ остались бы без следа именно
        тогда, когда он нужен, — и снимок затирал бы их устаревшими строками.
        """
        if object_name in claimed:
            return True
        owner = self.metadata.owner_of(object_name)
        return owner is not None and owner in claimed

    def _before_schema_change(self, object_name, added, changed, key_changed):
        """Решение до первого DDL: dbmerge фиксирует каждую новую колонку отдельно."""
        reasons = []
        if added:
            reasons.append(f'new columns in {object_name}: {", ".join(sorted(added))}')
        if changed:
            detail = ', '.join(f'{c} ({a} -> {b})' for c, (a, b) in sorted(changed.items()))
            kind = 'primary key' if key_changed else 'source column'
            reasons.append(f'{kind} type changed in {object_name}: {detail}')
        reason = '; '.join(reasons)
        run = self._load_run.get()
        if run is not None:
            if run.partial:
                reason += ' (detected during date-limited full load)'
            elif object_name in run.processed or key_changed:
                reason += ' (detected during full load)'
            else:
                # Первая запись данной таблицы, не первая страница очередного окна.
                # Заказ уже выполняется — не продлеваем его. При отсутствии заказа
                # страхуем прямой/плановый запуск на случай аварии после ALTER.
                if self._automatic_full_load and run.recovery_at is None:
                    run.recovery_at = self.metadata.require_full_load(
                        run.name, reason=reason, only_if_idle=True)
                logger.info('Current full load of %s covers %s', run.name, reason)
                return
        self._request_full_load(object_name, reason)

    def list_objects(self) -> list[str]:
        """
        Список имён объектов 1С, доступных для выгрузки (документы/справочники и регистры).

        Табличные части исключаются: они приходят вложенно с владельцем и грузятся вместе с ним, а
        отдельно full_load их и не примет (см. _refuse_table_part). Классы из METADATA_ONLY_TYPES
        исключаются тоже: их метаданные читаются ради регистра бухгалтерии, но выгружать их мы не
        беремся (см. SUPPORTED_TYPES).

        Метаданные при необходимости подгружаются (первый сетевой запрос). Удобно, чтобы узнать,
        что передавать в full_load.

        Имена — как в 1С (кириллица). В full_load годится и такое имя, и имя таблицы в БД: он
        принимает обе формы (см. MetadataReader.resolve_object_name). Список имён таблиц лежит в
        реестре onecdc_metadata_objects, колонка object_full_name_en.
        """
        if not self.metadata.is_loaded:
            self.metadata.get_metadata()
        return [name for name, obj in self.metadata.items()
                if not obj.is_table_part and name.startswith(SUPPORTED_TYPES)]

    def _refuse_table_part(self, object_name: str) -> None:
        """
        Отказ выгружать табличную часть напрямую — с именем владельца, который её и привезёт.

        Табличная часть в OData — отдельная сущность, и `full_load`, натравленный прямо на неё,
        листал её плоскими строками. Пагинация при этом работала (ключ страницы дополняется
        `LineNumber`, иначе строки одного владельца равны по `Ref_Key` и порядок между запросами
        не воспроизводится), а вот запись — нет: `DBWriter.save` заменяет группу целиком, считая,
        что страница несёт её целиком. Строки одного владельца, разложенные по двум страницам,
        помечали друг друга выпавшими из набора — вторая страница гасила первую, и в таблице
        оставался хвост вместо всей части. Guard по `merged_on` тут не спасает: отметка берётся на
        каждую страницу заново, поэтому первая для второй уже «старая».

        Чинить этот режим незачем — он ничего не даёт. Строки табличной части поступают вложенными
        в entry владельца и в изменениях, и в его полной выгрузке, то есть всегда целой группой, а
        толстый владелец и так листается подобранным под его вес размером страницы. Осиротевшие
        строки (владельца удалили физически) помечает отдельный проход по его состоянию.
        """
        owner = self.metadata.owner_of(object_name)
        if owner is None:
            return
        raise ValueError(
            f'{object_name} is a table part and cannot be loaded on its own: its rows would be '
            f'split across pages, and each page marks the rows of the previous one as missing. '
            f'Load its owner instead — full_load({owner!r}) brings the table part with it.')

    @_load_mode_tag(LOAD_MODE_FULL)
    def full_load(self, object_name: str, batch_size: int = 1000,
                  date_field: str | None = None,
                  date_from: date | datetime | str | None = None,
                  date_to: date | datetime | str | None = None,
                  mark_missing: bool = True,
                  skip_if_busy: bool = True, *, reason: str = 'direct call',
                  record_completion: bool = False, _source: str = 'direct') -> int:
        """
        Прочитать объект 1С и обновить его таблицу вместе с табличными частями.

        Большие объекты с подходящим полем даты читаются окнами; подчинённые регистратору
        регистры с таким полем сразу используют окна. `$skip` не обеспечивает согласованного
        снимка меняющегося источника; ограничения описаны в DESIGN.md.

        По умолчанию вызов управляет захватом объекта, но не записывает завершение в реестр
        объектов. При остановке между страницами вызывается
        FullLoadStopped; незавершённый прогон не помечает непрочитанные строки отсутствующими.

        Args:
            object_name: Имя объекта 1С или закреплённое имя таблицы БД. Для табличной
                части передавайте имя владельца, не имя самой части.
            batch_size: Верхняя граница числа записей на странице; фактический размер
                подбирается по объёму ответа.
            date_field: Поле даты в 1С или имя его колонки в БД; обязательно при любой границе.
            date_from: Включительная нижняя граница периода (`date`, `datetime` без пояса
                или ISO-строка); `None` не ограничивает начало.
            date_to: Включительная верхняя граница периода; `date` включает весь день,
                `datetime` без пояса или ISO-строка задают момент. `None` не ограничивает конец.
            mark_missing: После успешного чтения помечать строки, отсутствующие в загруженной области.
            skip_if_busy: Пропустить занятый объект, записать предупреждение и вернуть `0`.
                При `False` вместо пропуска вызывается `FullLoadBusy`.
            reason: Причина запуска для журнала.
            record_completion: При успешной выгрузке всего объекта записать метрики и снять
                только заказ, поступивший до старта. Для ограниченного периода недопустимо.
            _source: Внутренний источник запуска для журнала: direct, cron или queue.

        Returns:
            Сумма изменений строк по страницам и шагу пометки, не число прочитанных
            или уникальных строк.
        """
        if not self.metadata.is_loaded:
            self.metadata.get_metadata()

        # Имя объекта и имя поля даты принимаются в обеих формах — как в 1С и как в БД
        # (`Document_ЗаказКлиента` / `Document_ZakazKlienta`, `Дата` / `Data`), см.
        # MetadataReader.resolve_object_name. FullLoadCron принимает те же формы; Handler.ON —
        # только имена таблиц БД из реестра объектов.
        batch_size = _check_batch_size(batch_size)
        date_from = _check_period_bound(date_from, 'date_from')
        date_to = _check_period_bound(date_to, 'date_to')
        if record_completion and (date_from is not None or date_to is not None):
            raise ValueError('record_completion requires a full load without date bounds')
        object_name = self.metadata.resolve_object_name(object_name)
        self._refuse_table_part(object_name)
        if date_field:
            date_field = self.metadata.resolve_field_name(object_name, date_field)

        def load() -> int:
            # Один старт по часам БД для пометки пропавших строк и подтверждения заказа.
            # Берём после захвата: заказы из времени ожидания обслужит этот прогон.
            registered = self.metadata.objects_table is not None
            start_reason = reason
            if registered:
                order, started_at = self.metadata.start_full_load(object_name)
                if _source == 'queue':
                    if not order.full_load_is_required or order.absent_from_metadata:
                        logger.debug('Skipping stale full-load job for %s', object_name)
                        return 0
                    start_reason = order.full_load_request_reason or 'pending request; reason not specified'
            else:
                started_at = self.writer.db_now()
            start_reason = '; '.join(start_reason.splitlines()) or 'reason not specified'
            started = time.monotonic()
            log = self.onecdc_replicator_log
            log_id = log.start(self._owner_label, object_name, None, LOAD_TYPE_FULL,
                               source=_source, reason=start_reason)
            run = _LoadRun(object_name, log_id, date_from is not None or date_to is not None)
            token = self._load_run.set(run)
            pending = False
            try:
                logger.info('Full load of %s started: source=%s, reason=%s, period=%s, batch_size=%s',
                            object_name, _source, start_reason, _selection_title(date_from, date_to), batch_size)
                rows_modified = self._load_object(object_name, batch_size=batch_size,
                                                  date_field=date_field, date_from=date_from,
                                                  date_to=date_to, mark_missing=mark_missing,
                                                  started_at=started_at)
                self._check_not_stopping(object_name)
                with self.engine.begin() as conn:
                    if registered and record_completion:
                        pending = self.metadata.mark_full_loaded(
                            object_name, rows_modified=rows_modified, reason=start_reason,
                            minutes=round((time.monotonic() - started) / 60, 3),
                            started_at=started_at, owner=self._full_load_claim.owner,
                            initial_reason=order.full_load_request_reason,
                            recovery_at=run.recovery_at, connection=conn)
                    elif run.recovery_at is not None:
                        self.metadata.clear_recovery_request(conn, object_name, run.recovery_at,
                                                             self._full_load_claim.owner)
                    log.write_result(log_id, finish=True, connection=conn,
                                     skipped_entries=run.skipped_entries,
                                     mark_missing_performed=run.marking_performed,
                                     error_message=run.first_error)
            except Exception as exc:
                log.failed(log_id, exc, stopped=isinstance(exc, FullLoadStopped))
                raise
            finally:
                self._load_run.reset(token)
            if run.skipped_entries:
                logger.error('Full load of %s completed_with_errors: %s entries or groups skipped; '
                             'mark_missing=%s', object_name, run.skipped_entries, run.marking_performed)
            logger.info('Full load of %s finished (%s records, %s rows modified, %s)',
                        object_name, run.records, rows_modified, format_duration(time.monotonic() - started))
            if pending:
                logger.info('A newer full-load request remains pending for %s', object_name)
            return rows_modified

        # Захват — здесь, а не у вызывающего: занимать объект до того, как загружены
        # метаданные, бессмысленно (реестра ещё нет, занимать негде — CDC-33), а после них это
        # одно и то же место для всех, кто выгружает: и для фонового потока, и для расписания,
        # и для прямого вызова из пользовательского скрипта. Одна точка захвата — одна точка
        # освобождения.
        if not self._full_load_claim.is_ready:
            # Реестра нет — координировать не с кем: захватить объект не мог никто. В боевом
            # пути сюда не попасть (метаданные выше как раз его и заводят), но молча подменять
            # заслон на его отсутствие нельзя.
            logger.warning("Full load of %s runs without a claim: the object registry is not "
                           "ready", object_name)
            return load()
        with self._full_load_claim.hold(object_name) as claimed:
            if not claimed:
                if not skip_if_busy:
                    raise FullLoadBusy(object_name)
                # Не ошибка: объект прямо сейчас выгружает кто-то другой, и делать ту же работу
                # второй раз незачем — это самая дорогая операция для 1С.
                logger.warning("Full load of %s is already running elsewhere, skipping",
                               object_name)
                return 0
            return load()

    def _load_object(self, object_name: str, *, batch_size: int, date_field: str | None,
                     date_from, date_to, mark_missing: bool, started_at: datetime) -> int:
        """
        Сама выгрузка: имена уже разрешены, объект уже занят (см. full_load). Отдельным методом
        только ради этого — чтобы захват и освобождение были видны одним блоком, а не терялись
        в сотне строк постраничного чтения.
        """
        # Ключ сортировки: справочник/документ → [Ref_Key], регистраторный → [Recorder]/
        # [Recorder_Key], независимый регистр → весь первичный ключ (составной ключ).
        initial_metadata = self.metadata.get(object_name)
        key_fields = self._full_load_key(object_name)
        date_filter = self._build_date_filter(object_name, date_field, date_from, date_to)

        reader = DataReader(self._odata_url, self.metadata, odata_auth=self._odata_auth,
                            request_timeout=self._request_timeout,
                            max_response_bytes=self._max_response_bytes)
        # Полная выгрузка = базовая версия: ниже любого номера пакета изменений (>=1), и заодно
        # след автора строки для guard'а вставки (см. FULL_LOAD_MESSAGE_NO).
        reader.exchange_message_no = FULL_LOAD_MESSAGE_NO
        reader.full_load_target = object_name

        # Поле, по которому объект можно порезать на периоды, если он окажется глубоким.
        partition_field = self._partition_date_field(object_name, date_field)
        selection_fields = set(key_fields) | {f for f in (date_field, partition_field) if f}

        def check_selection(snapshot):
            current = snapshot.get(object_name)
            if (current is None or current.primary_key != initial_metadata.primary_key
                    or any(current.get(f) != initial_metadata.get(f) for f in selection_fields)):
                raise SourceTypeError(f'{object_name}: full-load sort key or filter changed in $metadata; '
                                      'restart the full load from the first page')

        run = self._load_run.get()
        log_id = run.log_id
        logger.debug("Full load of %s (batch_size=%s, key=%s, date_filter=%s, "
                    "partition_field=%s)", object_name, batch_size, key_fields,
                    date_filter, partition_field)
        total = 0
        rows_modified = 0
        # Ключи прогона: собираются постранично, в конце по ним помечаются пропавшие строки.
        # ExitStack — чтобы одноразовая таблица гарантированно удалилась и при ошибке прогона.
        keys = self._full_load_keys(object_name) if mark_missing else None
        if keys is None:
            # Молчание здесь читалось бы как «пропавших не нашлось». Разница существенная:
            # физическое удаление в обмен не приходит, и с выключенной пометкой такие
            # строки остаются в таблице навсегда.
            logger.info("Full load of %s: mark_missing is off — rows gone from 1C will stay "
                        "as they are", object_name)
        stack = ExitStack()
        with stack:
            if keys is not None:
                stack.enter_context(keys)
            page_args = dict(reader=reader, key_fields=key_fields,
                             batch_size=batch_size, keys=keys, log_id=log_id,
                             check_selection=check_selection)
            if partition_field and self._is_record_set_object(object_name):
                # Регистр в режиме набора записей читаем окнами сразу. На любой запрос к нему 1С
                # поднимает в память сервера приложений все строки выборки и только потом
                # отрезает $top/$skip — проверено на регистре прогноза (см. DESIGN.md, «Если 1С
                # всё же не осилила страницу»). Без фильтра это весь регистр на каждой странице:
                # для большого регистра памяти не хватает даже при $top=1, а небольшой
                # загружается заново для каждой страницы. Окно ограничивает выборку; для
                # небольшого регистра такой обход требует лишь одного запроса на месяц истории.
                logger.info("Full load of %s: record set register, reading it by %s windows of "
                            "%s days right away", object_name, partition_field,
                            FULL_LOAD_WINDOW_DAYS)
                exhausted = False
            else:
                # Остальное сначала читаем как есть — без окон и без лишних запросов. Мелкому
                # объекту (а таких большинство) окна только вредят: он укладывается в пару
                # страниц, а за обход пришлось бы заплатить запросом на каждое окно истории,
                # даже пустое. Лимит страниц и отказ «не собрать даже одну запись» режут
                # выборку, только если резать вообще есть по чему.
                records, modified, exhausted = self._load_pages(
                    object_name, extra_filter=date_filter, **page_args,
                    selection=_selection_title(date_from, date_to),
                    max_pages=FULL_LOAD_PARTITION_MAX_PAGES if partition_field else None,
                    can_cut=partition_field is not None)
                total += records
                rows_modified += modified
                if not exhausted:
                    # Объект глубокий или тяжёлый. Глубокий — $skip уже уходит далеко, и дальше
                    # цена растёт квадратично: 1С на каждый запрос строит выборку заново,
                    # сортирует и отбрасывает первые N строк. Тяжёлый — 1С не собирает выборку
                    # даже ради одной записи. Лечится одинаково: окнами по периоду. Фильтр по
                    # дате переводит запрос на индекс (Дата у документа, Период у регистра входят
                    # в него), и собирается маленький кусок. Прочитанные страницы перезапишутся
                    # теми же значениями — выгрузка идемпотентна, и это дешевле, чем гадать о
                    # размере объекта заранее ($count 1С не отдаёт).
                    logger.info("Full load of %s: deep or heavy object, re-reading it by %s "
                                "windows of %s days", object_name, partition_field,
                                FULL_LOAD_WINDOW_DAYS)

            if not exhausted:
                records, modified = self._load_by_windows(
                    object_name, reader=reader, date_field=partition_field,
                    date_filter=date_filter, page_args=page_args)
                total += records
                rows_modified += modified

            if keys is not None:
                check_selection(self.metadata.data)
            if keys is not None and run.incomplete_keys:
                logger.error('Full load of %s: skipping mark_missing because some keys are unknown',
                             object_name)
            elif keys is not None:
                # Пометка — только здесь, после последней страницы: прогон, упавший на середине,
                # объявил бы «пропавшим» весь непрочитанный хвост объекта.
                rows_modified += self._mark_missing_rows(
                    object_name, keys, started_at, log_id=log_id,
                    date_column=(self.name_mapper.map_field_name(date_field, object_name)
                                 if date_field else None),
                    date_from=date_from, date_to=date_to)
                run.marking_performed = True
        run.records = total
        return rows_modified


    def _load_pages(self, object_name: str, *, reader: DataReader, key_fields: list[str],
                    extra_filter: str | None, batch_size: int, keys, log_id,
                    max_pages: int | None, selection: str,
                    can_cut: bool = False, check_selection=None) -> tuple[int, int, bool]:
        """
        Постраничное чтение одной выборки (объект целиком либо его окно по периоду) с записью
        каждой страницы. Возвращает (сколько записей прочитано, сколько строк изменено, дочитано ли
        до конца).

        max_pages ограничивает число страниц: превышение означает «выборка слишком глубокая», и
        вызывающий режет её на меньшие периоды (см. full_load). None — читать до конца.

        can_cut — вызывающий умеет сузить выборку. Тогда отказ 1С даже на одной записи тоже
        возвращается как «не дочитано», а не пробрасывается: выборку режут окнами по периоду. У
        регистра в режиме набора записей так возвращается уже первый отказ сервера, без
        уменьшения страницы.

        selection — подпись выборки для лога: окно обхода или период прогона. Каждый запрос к 1С
        пишется строкой ДО отправки, вместе с `$skip` и `$top`, — иначе про запрос, висящий до
        таймаута чтения (15 минут), в логе не было бы вообще ничего, и «прогон идёт» было бы не
        отличить от «прогон стоит».
        """
        skip = 0
        total = 0
        rows_modified = 0
        pages = 0
        # Начинаем с размера, подобранного по этому объекту раньше, иначе — с пробной страницы.
        page_size = min(batch_size,
                        self._full_load_page_size.get(object_name, FULL_LOAD_PROBE_BATCH),
                        self._full_load_page_limit.get(object_name, batch_size))
        while True:
            # Отметка берётся на каждую страницу, а не одна на прогон. Guard'ы снимка проверяют
            # «строку не переписали после того, как мы прочитали эти данные», и точка отсчёта у
            # них — момент чтения страницы. С одной отметкой на прогон группа, разрезанная
            # границей страниц (табличная часть одного владельца), блокировала сама себя:
            # строки, записанные предыдущей страницей, выглядели как чужое свежее изменение,
            # и остаток группы молча не вставлялся (87 строк в 1С → 84 в БД).
            #
            # Не «сейчас», а граница по журналу dbmerge. merged_on штампуется внутри
            # merge-транзакции, а коммитится позже: чужой merge, начавшийся до нашего чтения и
            # закоммиченный после, оставил бы merged_on левее «сейчас», guard счёл бы строку
            # старой, и снимок затёр бы свежее изменение. Брошенные строки реестра границу не
            # держат после истечения heartbeat TTL. Предыдущая страница уже завершила запись.
            # Таблицы объекта считаются на страницу, а не один раз на прогон: табличная часть
            # может появиться в метаданных уже по ходу выгрузки (их перечитывает data_reader), и
            # тогда её merge не держал бы границу. Обращение локальное, в сеть не ходит.
            page_started_at = self.tracker.safe_boundary(
                self._full_load_tables(object_name), schema=self.db_schema or '')
            # Параметры запроса — ДО его отправки: это единственный момент, когда их видно у
            # запроса, который не вернётся. Размер страницы подбирается по весу ответа и
            # опускается отказами, поэтому $top в строке — фактический, а не batch_size.
            logger.info("Full load of %s: reading %s $skip=%s $top=%s",
                        object_name, selection, skip, page_size)
            request_started = time.monotonic()
            if check_selection is not None:
                check_selection(self.metadata.data)
            try:
                page = reader.read_object(object_name, top=page_size, key_fields=key_fields,
                                          extra_filter=extra_filter, skip=skip)
            except (requests.RequestException, ResponseTooLargeError) as exc:
                # Страница не по зубам серверу 1С — уменьшаем её и повторяем с того же места.
                # Смещение не сдвигалось. Что считается «не по зубам» — см. _page_too_heavy:
                # раньше здесь ловился только HTTPError, и ReadTimeout пролетал мимо. А read
                # timeout у нас 15 минут: прогон падал на сороковой странице, через минуту
                # начинался заново с той же страницы и того же размера — сутки нагрузки на 1С без
                # единой полезной записи.
                if not _page_too_heavy(exc):
                    raise
                if (can_cut and isinstance(exc, requests.HTTPError)
                        and self._is_record_set_object(object_name)):
                    # Регистру в режиме набора записей уменьшение страницы при отказе сервера не
                    # поможет: 1С поднимает в память все строки выборки и только потом отрезает
                    # $top (см. _load_object). Такой отказ означает «выборка велика», и лечится он
                    # сужением окна — сразу, без двух заведомо провальных запросов 20 → 5 → 1.
                    # Уменьшение остаётся за отказами, которые от страницы зависят: слишком
                    # большой ответ и таймаут чтения. Потолок не трогаем: он выведен из них.
                    logger.warning("Full load of %s: 1C refused a record set selection (%s), "
                                   "cutting it by period", object_name, exc)
                    return total, rows_modified, False
                if page_size <= FULL_LOAD_MIN_BATCH:
                    if not can_cut:
                        raise
                    # 1С не отдаёт даже одну запись, то есть дорог не размер страницы, а сборка
                    # всей выборки: платформа строит её целиком, и $top тут не помогает. Так
                    # может вести себя большой регистр: без фильтра — 500 «Недостаточно
                    # памяти» и на $top=1, а окно за месяц отдаётся за 10 секунд. Сузить выборку
                    # умеет вызывающий — окнами по периоду.
                    #
                    # Потолок размера страницы снимаем: он выведен из отказов, которые от размера
                    # не зависели, и узкое окно, унаследовав его, читалось бы по одной записи за
                    # запрос. Если entry действительно толстые, окно подберёт размер заново.
                    self._full_load_page_limit.pop(object_name, None)
                    self._full_load_page_size.pop(object_name, None)
                    logger.warning("Full load of %s: 1C cannot build this selection even for a "
                                   "single entry, cutting it by period", object_name)
                    return total, rows_modified, False
                page_size = max(FULL_LOAD_MIN_BATCH, page_size // FULL_LOAD_BATCH_DIVISOR)
                # Потолок, а не просто новый размер. Подбор по весу (_next_page_size) считает
                # страницу из байтов ответа, а 1С падает не только от них: толстый документ валит
                # сборку во временных файлах, отдав перед этим лёгкий ответ. Без потолка первая же
                # удавшаяся страница вернула бы размер к batch_size — и следующий запрос снова лёг
                # бы: 500 → уменьшили → успех → вернулись → 500. Потолок только опускается и живёт
                # столько же, сколько подобранный размер, — до конца процесса.
                self._full_load_page_limit[object_name] = page_size
                self._full_load_page_size[object_name] = page_size
                logger.warning("Full load of %s: page failed, retrying with batch_size=%s "
                               "(and not going above it again)", object_name, page_size)
                continue
            if check_selection is not None:
                check_selection(reader._response_metadata or self.metadata.data)
                check_selection(self.metadata.data)
            # Чем ответ обошёлся. На DEBUG, потому что при INFO строка выше уже отвечает на
            # вопрос «что сейчас читается», а вес и время нужны, когда разбираются, почему
            # страница ужалась или окно оказалось тяжёлым.
            logger.debug("Full load of %s: read %s $skip=%s $top=%s — %s entries, %s in %s",
                         object_name, selection, skip, page_size, page,
                         format_bytes(reader.last_response_bytes),
                         format_duration(time.monotonic() - request_started))
            run = self._load_run.get()
            if reader.skipped_entries:
                run.skipped_entries += reader.skipped_entries
                run.incomplete_keys |= reader.incomplete_keys
                if run.first_error is None:
                    run.first_error = next(iter(reader.failed_objects.values()), 'invalid Atom category').split(':')[0]
            if keys is not None and not run.incomplete_keys:
                # Ключи страницы — до сохранения: если save упадёт, прогон не закончится и
                # пометка не выполнится, а лишние ключи в одноразовой таблице никому не мешают.
                keys.add(self._page_keys(object_name, reader))
            for obj_name, data_object in reader.items():
                # Много страниц/объектов пишутся в одну строку лога — счётчики суммируются в БД.
                result = self.writer.save(obj_name, data_object,
                                          full_load_started_at=page_started_at)
                self.onecdc_replicator_log.write_result(log_id, result)
                if result is not None and data_object.data_length:
                    self._load_run.get().processed.add(obj_name)
                rows_modified += _rows_modified(result)
            total += page
            pages += 1
            self._check_not_stopping(object_name)
            if page < page_size:
                break
            if max_pages is not None and pages >= max_pages:
                # Дочитать можно и так, но дальше $skip уходит в глубину — пусть вызывающий
                # порежет выборку на меньшие периоды.
                return total, rows_modified, False
            skip += page
            page_size = self._next_page_size(object_name, page_size, page,
                                             reader.last_response_bytes, batch_size)
        return total, rows_modified, True

    def _partition_date_field(self, object_name: str, date_field: str | None) -> str | None:
        """
        Поле, по которому режем выгрузку на периоды: заданное пользователем либо угаданное по
        метаданным — Date у документа, Period у регистра. У справочника даты нет, и это
        нормально: он и не растёт так, чтобы $skip стал проблемой.

        Имя проверяем по метаданным, а не по классу объекта: набор полей 1С отдаёт в $metadata,
        и опираться на него надёжнее, чем на разбор имени.
        """
        properties = self.metadata.get(object_name) or {}
        if date_field:
            return date_field
        for candidate in PARTITION_DATE_FIELDS:
            if properties.get(candidate) == 'DateTime':
                return candidate
        return None

    def _load_by_windows(self, object_name: str, *, reader: DataReader, date_field: str,
                         date_filter: str | None, page_args: dict) -> tuple[int, int]:
        """
        Перечитывает объект окнами ПО периоду, от свежих к старым. Возвращает (прочитано записей,
        изменено строк).

        Окна отмеряются в днях (FULL_LOAD_WINDOW_DAYS), а не календарными месяцами: календарь тут
        ни при чём, размер окна выбирается по глубине $skip, а не по названию месяца. Границы —
        полные datetime: и `Дата` документа, и `Период` записи регистра хранят время, и окно,
        обрезанное до полуночи, либо оставило бы дыру, либо заставило перечитывать сутки.

        Порядок обхода:

        1. Открытое окно вверх `[anchor, +inf)`. Им забираются даты в будущем (у регистра прогноза
           это заметная часть данных) и всё, что создаётся уже во время прогона.
        2. Вниз окнами `[cursor - window, cursor)`, встык: end одного окна = start следующего,
           поэтому пропустить между ними нельзя ничего.
        3. Хвост `(-inf, cursor)` одним сплошным $skip — как только подряд попалось
           FULL_LOAD_EMPTY_WINDOWS_TO_STOP пустых окон (см. ниже).

        Оба конца открыты всегда, иначе строки за крайними границами терялись бы. Если открытое
        окно 1С не собирает даже ради одной записи, оно режется окнами тем же обходом, от своей
        границы наружу: вверх `[cursor, cursor + window)`, вниз — как в шаге 2. Пустые окна снова
        заканчиваются открытым окном за последним из них.

        Окно, не дочитанное за лимит страниц или не собранное 1С даже на одной записи, сужается
        (делится на FULL_LOAD_WINDOW_DIVISOR) и перечитывается с того же места — заново, а не с
        середины: страницы упорядочены по ключу, а не по дате, и какие строки уже прочитаны, в
        терминах периода неизвестно. Дойдя до FULL_LOAD_WINDOW_MIN_DAYS, окно читается без лимита
        страниц, а отказ 1С пробрасывается: дробить дальше бессмысленно. Обратно окно не растёт
        (см. FULL_LOAD_WINDOW_DAYS).

        Где остановиться — зависит от того, отдаёт ли 1С границы периода (_supports_date_bounds):

        - документ: границы точные. `anchor` берётся у самой поздней даты, поэтому пустой промежуток
          между ней и «сейчас» не перебирается окнами впустую, а обход заканчивается ровно на окне,
          накрывшем самую раннюю дату, — хвост не нужен;
        - регистр в режиме набора записей: границ нет, `$orderby` по дате платформа молча
          игнорирует. `anchor` — «сейчас», а конец истории нащупывается пустыми окнами:
          FULL_LOAD_EMPTY_WINDOWS_TO_STOP подряд означают, что данных ниже, скорее всего, не
          осталось. «Скорее всего» — поэтому остаток и добирается хвостовым окном, а не
          отбрасывается: дыра в истории длиннее трёх окон иначе стоила бы потерянных строк.
        """
        total = 0
        rows_modified = 0

        def read(start, end, *, max_pages, can_cut=True):
            nonlocal total, rows_modified
            window = self._window(object_name, date_field, start, end)
            records, modified, exhausted = self._load_pages(
                object_name, extra_filter=_and_filters(window.filter, date_filter),
                selection=window.title, max_pages=max_pages, can_cut=can_cut, **page_args)
            total += records
            rows_modified += modified
            logger.debug("Full load of %s: window %s — %s records%s", object_name, window.title,
                         records, '' if exhausted else ' (not read through, cutting it)')
            self._check_not_stopping(object_name)
            return records, exhausted

        def walk(cursor, *, up, oldest=None):
            """
            Обход окнами от cursor наружу: вниз — к старым, вверх — к будущим. Заканчивается
            окном, накрывшим oldest (только вниз и только при известной границе), либо открытым
            окном за пустыми — оно читается последним, чтобы за краем ничего не осталось.
            """
            window_days = FULL_LOAD_WINDOW_DAYS
            empty_in_a_row = 0
            while up or oldest is None or cursor > oldest:
                if empty_in_a_row >= FULL_LOAD_EMPTY_WINDOWS_TO_STOP:
                    # Дальше шагать окнами не по чему: остаток добираем одним окном без внешней
                    # границы. Дороже одного окна, но дешевле сотен пустых — и ничего не теряем.
                    logger.info("Full load of %s: %s empty windows in a row, reading everything "
                                "%s %s in one go", object_name, empty_in_a_row,
                                'from' if up else 'below', cursor)
                    _, exhausted = read(*((cursor, None) if up else (None, cursor)),
                                        max_pages=None)
                    if exhausted:
                        return
                    # Остаток 1С целиком не собирает — значит, он не пуст: шагаем дальше.
                    empty_in_a_row = 0
                    continue
                span = timedelta(days=window_days)
                start, end = (cursor, cursor + span) if up else (cursor - span, cursor)
                # Окно, накрывшее самую раннюю дату, — последнее: ниже ничего нет, и лимит страниц
                # ему уже не нужен, дробить всё равно нечего.
                last = not up and oldest is not None and start <= oldest
                narrowest = window_days <= FULL_LOAD_WINDOW_MIN_DAYS
                records, exhausted = read(
                    start, end, can_cut=not narrowest,
                    max_pages=None if last or narrowest else FULL_LOAD_PARTITION_MAX_PAGES)
                if not exhausted:
                    # Глубоко или тяжело даже в этом окне — сужаем и перечитываем тот ЖЕ отрезок.
                    window_days = max(FULL_LOAD_WINDOW_MIN_DAYS,
                                      window_days // FULL_LOAD_WINDOW_DIVISOR)
                    logger.info("Full load of %s: window %s is deep or heavy, narrowing to %s "
                                "days", object_name,
                                self._window(object_name, date_field, start, end).title,
                                window_days)
                    continue
                cursor = end if up else start
                if last:
                    return
                # Пустые окна считаем всегда, а не только когда границу снизу спросить не у кого.
                # Известная граница доверия не заслуживает: 1С отдаёт её как есть, а в периоде
                # регистра сведений встречается мусор — пустая дата 1С (0001-01-01) или просто
                # промах пальцем (в демо-базе бухгалтерии лежит запись за 0209 год). Одна такая
                # запись заставляла шагать окнами от сегодняшнего дня до неё: 22 тысячи запросов
                # на регистр, внешне неотличимые от зависшего прогона. Теперь обход ограничен
                # плотностью данных, а не календарём, и древний хвост стоит трёх пустых окон плюс
                # одно сплошное чтение.
                empty_in_a_row = empty_in_a_row + 1 if records == 0 else 0

        # Сюда попадают только объекты, которые НЕ дочитались за лимит страниц, — то есть заведомо
        # непустые. Поэтому отсутствие границы здесь значит не «данных нет», а «границу взять не
        # удалось» (1С не отдала дату в первой строке, см. read_date_bound): переходим на тот же
        # путь, что у регистра, — нащупываем конец пустыми окнами и добираем остаток хвостом.
        # Раньше на этом месте прогон просто заканчивался, отчитавшись успехом на половине объекта.
        oldest = newest = None
        if self._supports_date_bounds(object_name):
            oldest = reader.read_date_bound(object_name, date_field, newest=False,
                                            extra_filter=date_filter)
            if oldest is None:
                logger.warning("Full load of %s: its %s boundaries are unknown — falling back to "
                               "probing the history with empty windows", object_name, date_field)
            else:
                newest = reader.read_date_bound(object_name, date_field, newest=True,
                                                extra_filter=date_filter)

        # «Сейчас» по часам этой машины, и годится любое приближение: окно вверх открыто, а вниз
        # мы идём встык, поэтому промах часов в любую сторону не создаёт дыры — только лишнее
        # пустое окно. Часы 1С ради этого спрашивать незачем.
        anchor = newest or datetime.now().replace(microsecond=0)

        _, exhausted = read(anchor, None, max_pages=None)
        if not exhausted:
            logger.info("Full load of %s: everything from %s is too heavy for one selection, "
                        "reading it by windows as well", object_name, anchor)
            walk(anchor, up=True)
        walk(anchor, up=False, oldest=oldest)
        return total, rows_modified

    def _request_full_load(self, object_name: str, reason: str) -> None:
        """Назначить повторную выгрузку после изменения схемы или предупредить об её отсутствии."""
        object_name = self.metadata.owner_of(object_name) or object_name
        if self._automatic_full_load:
            self.metadata.require_full_load(object_name, reason=reason)
        self._log_automatic_full_load(object_name, reason)

    def _queue_metadata_type_changes(self, snapshot, changes) -> None:
        """Заказать всю историю до публикации новых типов, даже если в CDC нет строк."""
        by_owner = {}
        for name, fields in sorted(changes.items()):
            owner = self.metadata.owner_of(name, snapshot=snapshot)
            if snapshot[name].is_table_part and owner is None:
                logger.warning('Cannot queue full load for %s: no table part owner in $metadata', name)
                continue
            detail = ', '.join(f'{field} ({old} -> {new})'
                               for field, (old, new) in sorted(fields.items()))
            by_owner.setdefault(owner or name, []).append(f'{name}: {detail}')
        for owner, reasons in by_owner.items():
            reason = 'field types changed in $metadata: ' + '; '.join(reasons)
            if self._automatic_full_load:
                self.metadata.require_full_load(owner, reason=reason)
            self._log_automatic_full_load(owner, reason)

    def _log_automatic_full_load(self, object_name: str, reason: str) -> None:
        if self._automatic_full_load:
            logger.info("Full load of %s queued: %s", object_name, reason)
        else:
            logger.warning("Full load of %s not queued (automatic_full_load=False): %s. "
                           "Run full_load(%r) to load history", object_name, reason, object_name)

    def _is_record_set_object(self, object_name: str) -> bool:
        """
        Отдаётся ли объект режимом набора записей: одна entry = набор движений регистратора, а не
        строка. Так 1С отдаёт регистры, подчинённые регистратору; у них на верхнем уровне entry
        лежат только Recorder, Recorder_Type и вложенная коллекция RecordSet с самими записями.

        Признак — заполненный object_key у объекта, который не является табличной частью. У
        табличной части object_key тоже заполнен (Ref_Key, по нему идёт scoped-удаление), но
        читается она плоскими строками, поэтому её сюда пускать нельзя.

        От этого зависит, как строится фильтр по дате (см. _Window.filter) и можно ли вообще
        спросить у 1С границы периода (см. _supports_date_bounds).
        """
        metadata_obj = self.metadata.get(object_name)
        if metadata_obj is None:
            return False
        return bool(metadata_obj.object_key) and not metadata_obj.is_table_part

    def _supports_date_bounds(self, object_name: str) -> bool:
        """
        Можно ли узнать у 1С самую раннюю и самую позднюю дату объекта одним запросом
        (`$top=1&$orderby=<дата>`, см. DataReader.read_date_bound).

        У документа — можно: `Date` лежит на верхнем уровне entry и входит в индекс.

        У регистра в режиме набора записей — нельзя, и это не «не поддерживается», а хуже:
        `$orderby=Period` платформа принимает с кодом 200 и молча игнорирует. Проверено на живой
        1С: `$orderby=Period`, `$orderby=Period desc` и запрос без сортировки отдают одну и
        ту же первую entry. Поэтому «первая строка упорядоченной выборки» у такого объекта не
        значит ничего, и границы приходится нащупывать пустыми окнами
        (FULL_LOAD_EMPTY_WINDOWS_TO_STOP).
        """
        return not self._is_record_set_object(object_name)

    def _window(self, object_name: str, date_field: str,
                start: datetime | None, end: datetime | None) -> _Window:
        """Окно [start, end) с фильтром, подходящим этому объекту (см. _Window)."""
        return _Window(date_field, start, end,
                       record_set=self._is_record_set_object(object_name))

    def _primary_key_columns(self, object_name: str) -> dict:
        """
        Первичный ключ объекта в терминах целевой таблицы: {колонка: тип SQLAlchemy}. По нему
        собираются ключи прогона и по нему же идёт анти-join пометки.

        Типы берём из самого primary_key, а не из полного набора полей: там лежат те же имена типов
        1С (см. MetadataReader._read_metadata_item_key), но набор гарантированно полный. У полей
        ключа, собранных не из $metadata напрямую, соответствия в списке полей может не быть —
        и обращение по ключу роняло бы прогон.
        """
        metadata_obj = self.metadata.get(object_name)
        return {self.name_mapper.map_field_name(field, object_name): type_mapping[type_name]
                for field, type_name in metadata_obj.primary_key.items()}

    def _full_load_keys(self, object_name: str) -> FullLoadKeys:
        """
        Одноразовая таблица ключей прогона (см. full_load_keys).

        Заодно убираем брошенные упавшими процессами: таблица снимается по выходу из блока, в том
        числе при ошибке, но убитый процесс (OOM, docker kill) оставляет её навсегда. Уборка —
        здесь, а не отдельным расписанием: это единственное место, где точно известно, что эти
        таблицы такое. Нечего убирать — один запрос к каталогу.
        """
        drop_orphaned_keys_tables(self.engine, self.db_temp_schema or self.db_schema)
        return FullLoadKeys(self.engine, target_table_name=self.name_mapper.map_object_name(object_name),
                            key_columns=self._primary_key_columns(object_name),
                            schema=self.db_temp_schema or self.db_schema)

    def _page_keys(self, object_name: str, reader: DataReader) -> list[dict]:
        """Ключи строк одной страницы — только самого объекта: табличные части поступают вложенно и
        помечаются вместе с владельцем (own-or-skip группы), отдельного снимка по ним нет."""
        data_object = reader.get(object_name)
        fields = self.metadata.get(object_name).primary_key
        columns = [(field, self.name_mapper.map_field_name(field, object_name))
                   for field in fields]
        rows = [{column: key[field] for field, column in columns} for key in reader.protected_keys]
        if data_object is not None:
            rows.extend({column: data_object.data[field][i] for field, column in columns}
                        for i in range(data_object.data_length))
        return rows

    def _mark_missing_rows(self, object_name: str, keys: FullLoadKeys, started_at,
                           log_id: int | None = None,
                           date_column: str | None = None,
                           date_from: date | datetime | str | None = None,
                           date_to: date | datetime | str | None = None) -> int:
        """
        Помечает строки, которых прогон в 1С не увидел, и сообщает об этом обработчикам.

        Не увидел — значит помечает, без переспрашивания. Кандидат мог не исчезнуть, а уехать за
        пределы прочитанного (у документа изменилась дата, у регистра — период регистратора), и
        тогда пометка ложная; снимается она сама, когда строка поступит изменением или следующей
        выгрузкой её нового периода. Почему переспрашивать перестали — см. DESIGN.md,
        «Пропавшие строки».
        """
        table_name = self.name_mapper.map_object_name(object_name)
        try:
            target = self.writer.target_table(table_name)
        except NoSuchTableError:
            # Таблицы нет: объект пуст и в 1С, и в БД (её создаёт первая же сохранённая страница).
            # Помечать нечего.
            logger.info("Full load of %s: nothing to mark, table %s does not exist yet",
                        object_name, table_name)
            return 0
        mark_field = self.name_mapper.map_field_name(IS_DELETED_OR_EMPTY_FIELD, object_name)
        scope = self._marking_scope(target, date_column, date_from, date_to)
        if scope is None and (date_from is not None or date_to is not None):
            # Прогон читал период, а ограничить пометку этим периодом не удалось — колонки даты в
            # целевой таблице нет (таблица старше поля в 1С либо старше нынешней схемы имён).
            # Помечать без области тут нельзя: кандидат — это строка, не встреченная прогоном, а
            # прогон видел одно окно, значит под пометку попала бы вся остальная таблица. Хуже
            # всего при пустом ответе 1С: ключей не собрано ни одного, и погашено было бы всё.
            # Поэтому отказываемся — непомеченная строка ждёт следующего прогона, а погашенная
            # таблица ждёт пересборки руками.
            logger.error("Full load of %s: refusing to mark missing rows — the run was limited to "
                         "a period, but %s has no column %s to limit the marking by. Load the "
                         "object without a period to mark its missing rows",
                         object_name, target.name, date_column)
            return 0
        reset_values = self._resource_reset_values(object_name, target)

        def mark_missing():
            return keys.mark_missing(target, started_at, mark_field,
                                     reset_values=reset_values, scope=scope)

        _, marked = self.tracker.exec(
            mark_missing, destination=(target.schema, target.name), scope='full_load')
        logger.info("Full load of %s: missing rows checked against %s collected keys%s — "
                    "%s rows marked deleted", object_name, keys.collected,
                    '' if scope is None else ' within the loaded period', marked)
        if marked and log_id is not None:
            self.onecdc_replicator_log.write_result(log_id, _marked_result(marked))
        # Владелец исчез — его табличные части обязаны разделить судьбу. Отдельным шагом, потому
        # что в ключах прогона их нет: они поступают вложенно и заменяются группой при приходе
        # владельца, а он не пришёл.
        marked += self._mark_orphaned_table_parts(object_name, target, started_at, log_id)
        return marked

    def _mark_orphaned_table_parts(self, object_name: str, target, started_at,
                                   log_id: int | None) -> int:
        """
        Помечает строки табличных частей, чей владелец помечен удалённым.

        Идёт после пометки владельца: не помеченный владелец своих частей не тянет, поэтому
        решение принимается один раз и в одном месте.

        Пометка каждой части регистрируется в dbmerge отдельно, под именем её таблицы.
        """
        owner_key = list(self._primary_key_columns(object_name))
        total = 0
        for part_name in self._table_parts_of(object_name):
            part_table_name = self.name_mapper.map_object_name(part_name)
            try:
                part = Table(part_table_name, MetaData(), schema=self.db_schema,
                             autoload_with=self.engine)
            except NoSuchTableError:
                continue        # часть ни разу не грузилась — помечать нечего
            part_metadata = self.metadata.get(part_name)
            # Связь с владельцем — object_key самой части (у табличной части это Ref_Key
            # владельца по построению, см. MetadataReader._get_object_key), а не хардкод имени.
            link = [self.name_mapper.map_field_name(field, part_name)
                    for field in (part_metadata.object_key or [])]
            if not link:
                logger.warning("Full load of %s: table part %s has no link to its owner, "
                               "its rows cannot be marked", object_name, part_name)
                continue
            mark_field = self.name_mapper.map_field_name(IS_DELETED_OR_EMPTY_FIELD, part_name)
            _, marked = self.tracker.exec(
                lambda: mark_orphaned_table_part(
                    self.engine, part, target, link, owner_key, started_at, mark_field),
                destination=(part.schema, part.name), scope='full_load')
            if marked:
                logger.info("Full load of %s: %s rows of %s were marked deleted — their "
                            "owner is gone from 1C", object_name, marked, part_name)
                if log_id is not None:
                    self.onecdc_replicator_log.write_result(log_id, _marked_result(marked))
            total += marked
        return total

    def _table_parts_of(self, object_name: str) -> list[str]:
        """Табличные части объекта — обратное к MetadataReader.owner_of."""
        prefix = object_name + '_'
        return [name for name, obj in self.metadata.items()
                if obj.is_table_part and name.startswith(prefix)
                and self.metadata.owner_of(name) == object_name]

    def _resource_reset_values(self, object_name: str, target) -> dict:
        """Числовые ресурсы регистра гасим в NULL вместе с пометкой — ровно как при выпадении
        строки из набора (см. DBWriter._resource_reset_values): SUM игнорирует NULL, и итог
        остаётся верным даже в запросе, забывшем фильтр по is_deleted_or_empty."""
        metadata_obj = self.metadata.get(object_name)
        column_types = metadata_obj.get_column_types()
        values = {}
        for resource in metadata_obj.resources:
            column = self.name_mapper.map_field_name(resource, object_name)
            if column in target.c and isinstance(column_types.get(resource), (Integer, Numeric)):
                values[column] = None
        return values

    @staticmethod
    def _odata_datetime(value: date | datetime | str) -> str:
        """OData-литерал datetime'YYYY-MM-DDTHH:MM:SS' из datetime/date (date → полночь) или строки.
        Форматирование — odata_datetime_value: год обязан быть четырёхзначным, иначе 1С отвечает
        400 (важно для пустой даты 1С, 0001-01-01).

        ISO-строка проходит через тот же форматтер, а не подставляется как есть: 1С требует
        полный литерал со временем, и datetime'2026-09-01' она отвергает с 400 «Ошибка при разборе
        опции запроса $filter» (проверено на реальной 1С), хотя ровно такую границу естественно
        написать в расписании. Строка, которую разобрать не удалось, идёт в запрос как есть —
        подставлять её пользователь мог осознанно, а 1С сама скажет, если литерал неверен."""
        if isinstance(value, str):
            try:
                value = datetime.fromisoformat(value)
            except ValueError:
                return f"datetime'{value}'"
        if isinstance(value, (datetime, date)):
            value = odata_datetime_value(value)
        return f"datetime'{value}'"

    @staticmethod
    def _marking_scope(target, date_column: str | None,
                       date_from: date | datetime | str | None,
                       date_to: date | datetime | str | None):
        """
        Условие «строка лежит в том же периоде, что читал прогон» — область пометки пропавших строк.

        Без него выгрузка ЗА период помечала бы всю остальную таблицу: кандидат — это строка, не
        встреченная в прогоне, а прогон видел только своё окно. Переспросить 1С про каждого
        кандидата было бы вторым способом, но его нет — см. DESIGN.md, «Не увидели — помечаем».

        Границы повторяют _build_date_filter буква в букву, иначе пометка и загрузка разойдутся на
        краю окна: чистая дата сверху включает весь день целиком, дата-время сравнивается как есть.

        None — ограничивать нечем: период не задан (прогон прочитал объект целиком, и кандидатом
        законно становится вся таблица) либо поля даты в целевой таблице нет.
        """
        if not date_column or (date_from is None and date_to is None):
            return None
        if date_column not in target.c:
            logger.warning("Marking scope skipped: %s has no column %s",
                           target.name, date_column)
            return None
        column = target.c[date_column]
        conditions = []
        if date_from is not None:
            conditions.append(column >= date_from)
        if date_to is not None:
            if isinstance(date_to, date) and not isinstance(date_to, datetime):
                conditions.append(column < date_to + timedelta(days=1))
            else:
                conditions.append(column <= date_to)
        return and_(*conditions)

    def _build_date_filter(self, object_name: str, date_field: str | None,
                           date_from: date | datetime | str | None,
                           date_to: date | datetime | str | None) -> str | None:
        """
        OData $filter по периоду (границы включительно). Возвращает None, если границы не заданы;
        требует date_field, если задана хотя бы одна граница.

        У регистра в режиме набора записей фильтр оборачивается в лямбду по вложенной коллекции —
        ровно как у окон обхода (см. _Window): плоское `Period ge ...` такой объект отвергает.

        Верхняя граница date_to:
        - чистая дата (date без времени) → включаем весь день целиком, даже если поле хранит
          дату-время: `date_field lt <дата+1 день, полночь>` (иначе `le 2026-06-30T00:00:00`
          отсекло бы все записи этого дня, кроме полуночи);
        - дата-время или строка → используем как есть: `date_field le <to>`.
        Нижняя граница date_from всегда включительна (`ge`); чистая дата = с начала дня (полночь).
        """
        if date_from is None and date_to is None:
            return None
        if not date_field:
            raise ValueError("full_load: date_from/date_to require date_field")
        record_set = self._is_record_set_object(object_name)
        field = f'{RECORD_SET_LAMBDA}/{date_field}' if record_set else date_field
        clauses = []
        if date_from is not None:
            clauses.append(f"{field} ge {Replicator._odata_datetime(date_from)}")
        if date_to is not None:
            if isinstance(date_to, date) and not isinstance(date_to, datetime):
                next_day = date_to + timedelta(days=1)
                clauses.append(f"{field} lt {Replicator._odata_datetime(next_day)}")
            else:
                clauses.append(f"{field} le {Replicator._odata_datetime(date_to)}")
        expression = " and ".join(clauses)
        if not record_set:
            return expression
        return f"{RECORD_SET_FIELD}/any({RECORD_SET_LAMBDA}: {expression})"

    def _next_page_size(self, object_name: str, page_size: int, entries: int,
                        response_bytes: int, batch_size: int) -> int:
        """
        Размер следующей страницы по фактическому весу выданной: сколько entry укладывается в
        FULL_LOAD_TARGET_BYTES. Вес entry у разных объектов различается на порядки (строка
        справочника — килобайты, документ с табличными частями или набор движений регистратора —
        мегабайты), поэтому единый batch_size либо гоняет лишние запросы, либо просит у 1С
        страницу в гигабайты. Сверху ограничивают batch_size и потолок, оставленный отказом 1С
        (_full_load_page_limit), снизу — FULL_LOAD_MIN_BATCH.
        """
        if not entries or not response_bytes:
            return page_size
        per_entry = response_bytes / entries
        fits = max(FULL_LOAD_MIN_BATCH, int(FULL_LOAD_TARGET_BYTES / per_entry))
        # Потолок отказа — сверху вместе с batch_size: вес ответа причину отказа не объясняет,
        # и без потолка подбор вернул бы размер к странице, которую 1С уже не осилила.
        page_size = min(batch_size, fits, self._full_load_page_limit.get(object_name, batch_size))
        self._full_load_page_size[object_name] = page_size
        return page_size

    def _full_load_lease_guard(self):
        """
        Условие «объект, который сейчас пишется снимком, всё ещё наш» — для вшивания в саму
        запись (см. DBWriter._still_ours).

        None, когда снимок не идёт: в режиме изменений guard'ов нет, а прямой вызов
        full_load на пустой базе может идти и без реестра. Условие поэтому строится только
        по факту захвата.

        Захват объекта живёт в реестре onecdc_metadata_objects, и условие — коррелированный
        EXISTS по нему. Дороже обычного guard'а на один подзапрос по первичному ключу небольшой
        таблицы, и это единственный способ проверить владение В момент записи, а не до неё.
        """
        objects = self._full_load_claim.held_objects()
        table = self.metadata.objects_table
        if not objects or table is None:
            return None
        return exists().where(
            table.c.object_full_name.in_(sorted(objects)),
            table.c[OWNER_FIELD] == self._full_load_claim.owner,
            table.c[HEARTBEAT_FIELD] >= DB_NOW_WITH_TIMEZONE
            - timedelta(seconds=CLAIM_HEARTBEAT_TTL))

    def _full_load_tables(self, object_name: str) -> list[str]:
        """
        Имена таблиц (в терминах реестра незавершённых merge), в которые пишет полная выгрузка
        объекта: сам объект и его табличные части — 1С отдаёт их вместе с владельцем, и страница
        сохраняет их той же записью.

        Табличные части в метаданных лежат отдельными объектами, названными «владелец_ЧастьИмени»,
        поэтому и ищутся по префиксу.
        """
        prefix = object_name + '_'
        names = [name for name in self.metadata.keys()
                 if name == object_name or name.startswith(prefix)]
        return [self.name_mapper.map_object_name(name) for name in names]

    def _full_load_key(self, object_name: str) -> list[str]:
        """
        Поля сортировки страниц full_load по метаданным объекта (список — потому что у
        независимого регистра ключ составной, см. read_object):
        - Ref_Key (справочник/документ) → ['Ref_Key'];
        - Recorder (регистраторный регистр) → ['Recorder']; одна entry = набор регистратора,
          поэтому страница не рвёт набор;
        - Recorder_Key (тот же регистраторный регистр, но с единственным типом регистратора — 1С
          отдаёт поле как Guid и без Recorder_Type) → ['Recorder_Key'];
        - иначе (независимый регистр сведений) → весь первичный ключ.
        Пустой первичный ключ → ValueError.
        """
        metadata_obj = self.metadata.get(object_name)
        primary_key = metadata_obj.primary_key if metadata_obj else {}
        for field in ('Ref_Key', 'Recorder', 'Recorder_Key'):
            if field in primary_key:
                return [field]
        if primary_key:
            return list(primary_key.keys())
        raise ValueError(f"full_load: no primary key for {object_name}")

    def run_forever(self, interval: float = 60.0, max_iterations: int = 0,
                    max_backoff: float = DEFAULT_MAX_BACKOFF) -> None:
        """
        Выполнять цикл изменений и обслуживать очередь фоновых полных выгрузок.

        Новые фоновые задания назначаются после успешного возврата run_once, в том числе
        если он пропустил занятый узел.

        SIGTERM/SIGINT и request_stop завершают цикл. Неначатые задания отменяются, выполняющиеся
        выгрузки проверяют остановку между страницами и окнами. Их запрос остаётся в реестре,
        а следующий запуск начинает чтение заново. После завершения освобождается аренда узла.
        Размер пула соединений рассчитывается отдельно от числа потоков; см. README_DB.md.

        Args:
            interval: Пауза после успешной итерации, в секундах, без учёта времени работы.
                `0` отключает паузы, в том числе после ошибок.
            max_iterations: Максимум попыток, включая неуспешные; `0` — без ограничения.
            max_backoff: Предельная пауза после ошибок, в секундах. Постоянные HTTP-ошибки
                и превышение предела ответа сразу устанавливают эту паузу. После успеха
                задержка сбрасывается до обычной.
        """
        # До пулов и потоков: цикл без плана обмена читать нечего, и узнать об этом лучше здесь,
        # чем по пустому логу через сутки.
        self._check_changes_are_configured()
        stop = StopSignal()
        self._stop_signal = stop
        logger.info("Starting replication loop (interval=%ss, max_iterations=%s, timeout=%ss)",
                    interval, max_iterations, self._request_timeout)
        self._replication_loop(stop, interval, max_iterations, max_backoff)
        logger.info("Replication loop stopped")

    def request_stop(self) -> None:
        """Запросить завершение текущего run_forever; полные выгрузки остановятся между страницами."""
        if self._stop_signal is not None:
            self._stop_signal.requested = True

    def _replication_loop(self, stop: StopSignal, interval: float, max_iterations: int,
                          max_backoff: float) -> None:
        """Тело run_forever: цикл run_once с backoff и фоновыми полными выгрузками."""
        iterations = 0
        delay = interval
        self._keep_node_lease = True
        executor = ThreadPoolExecutor(max_workers=self._full_load_workers,
                                      thread_name_prefix='full_load')
        try:
            while not stop.requested:
                try:
                    self.run_once()
                    delay = interval
                except InvalidExchangeNode:
                    raise
                except Exception as exc:
                    if interval <= 0:
                        _log_failure(exc, "Replication cycle failed, will retry")
                    elif isinstance(exc, ResponseTooLargeError):
                        # Повтор через минуту получит ровно тот же ответ, а его формирование стоит
                        # серверу 1С минут работы на таблице регистрации изменений. Уводим паузу
                        # на потолок сразу — как для неустранимой ошибки, потому что она и есть
                        # неустранимая, пока не настроят дроссель.
                        delay = max_backoff
                        _log_failure(
                            exc, "1C response is too large to accept — enable or tighten the "
                            "throttle in 1C so it registers fewer objects per package (see "
                            "README). Retry in %ss", delay)
                    elif _is_permanent_error(exc) and not _database_locked(exc):
                        delay = max_backoff
                        _log_failure(
                            exc, "Replication cycle failed with a permanent error (check "
                            "credentials, rights and exchange plan settings), retry in %ss", delay)
                    else:
                        delay = min(max(delay, interval) * BACKOFF_FACTOR, max_backoff)
                        _log_failure(exc, "Replication cycle failed, retry in %ss", delay)
                    self._require_full_load_for_new_objects()

                if not stop.requested:
                    try:
                        self._dispatch_full_loads(executor)
                    except Exception as exc:
                        _log_failure(exc, 'Cannot dispatch background full loads; will retry')

                iterations += 1
                if max_iterations > 0 and iterations >= max_iterations:
                    logger.info("Reached max_iterations (%s), stopping", max_iterations)
                    break

                stop.wait(delay)
        finally:
            # Не начатые выгрузки отменяем, а не дорабатываем. Выход из `with ThreadPoolExecutor`
            # — это shutdown(wait=True): пул дожидался всех поставленных заданий, включая ещё не
            # начатые, а ставятся они разом, по всему списку заказов. Очередь из десятка объектов
            # первичной выгрузки — это часы, и stop_grace_period контейнера их не покрывает:
            # дело кончалось SIGKILL посреди merge.
            #
            # Уже идущие выгрузки дожидаемся: они прервутся сами на границе страницы или окна
            # (см. _check_not_stopping), и ждать остаётся одну страницу, а не весь прогон.
            logger.info("Replication loop stopping: cancelling queued full loads and waiting for "
                        "the running ones to reach a page boundary")
            try:
                executor.shutdown(wait=True, cancel_futures=True)
            finally:
                self._keep_node_lease = False
                self.close()

    def __enter__(self) -> "Replicator":
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()

    def close(self) -> None:
        """
        Освободить аренду узла обмена и остановить фоновые потоки отметок активности.

        Не прерывает текущую загрузку. Для остановки run_forever сначала вызовите request_stop
        и дождитесь возврата из цикла. Сам run_forever вызывает close при штатном завершении.
        Дождитесь также завершения внешних вызовов full_load и расписаний. Собственный
        tracker закрывается; переданные tracker и engine остаются у вызывающего кода.
        """
        with ExitStack() as cleanup:
            if self._owns_tracker:
                cleanup.callback(self.tracker.close)
            cleanup.callback(self._full_load_claim.close)
            cleanup.callback(self._node_lease.close)
            self._node_lease.release(self._queue_guid)

    @contextmanager
    def claim_full_load(self, object_full_name: str):
        """
        Попробовать занять объект в общем реестре и освободить захват при выходе из блока.

        Контекст выдаёт True при успешном захвате, иначе False. Имя в форме таблицы БД
        разрешается по уже загруженным метаданным; метод сам не запрашивает их у 1С.
        Повторный захват занятого объекта, в том числе из того же потока, не удаётся.

        Для обычной выгрузки вызывайте full_load напрямую: он сам захватывает объект.
        Не вызывайте его внутри успешного claim_full_load того же объекта: он увидит
        занятый объект и пропустит его либо вызовет FullLoadBusy.

        Args:
            object_full_name: Полное имя объекта 1С или, если метаданные уже загружены,
                закреплённое имя таблицы БД.
        """
        if self.metadata.is_loaded:
            object_full_name = self.metadata.resolve_object_name(object_full_name)
        claimed = self._full_load_claim.claim(object_full_name)
        try:
            yield claimed
        finally:
            if claimed:
                self._full_load_claim.release(object_full_name)

    def _check_not_stopping(self, object_name: str) -> None:
        """
        Бросает FullLoadStopped, если процесс останавливают. Зовётся между страницами и окнами.

        Без этой проверки выгрузка дочитывалась до конца, сколько бы часов ни заняла, — а
        `stop_grace_period` контейнера это не покрывает, и дело кончалось SIGKILL посреди merge.
        Смотрим и свой StopSignal (его взводит request_stop), и процессный флаг: ручной full_load
        крутится без цикла, и своего сигнала у него нет.
        """
        if stop_requested() or (self._stop_signal is not None and self._stop_signal.requested):
            raise FullLoadStopped(
                f'Full load of {object_name} was interrupted by a stop signal; the request stays '
                f'in place and the load will start over after restart')

    def _dispatch_full_loads(self, executor: ThreadPoolExecutor) -> None:
        """
        Ставит в очередь пула полные выгрузки объектов с full_load_is_required.

        Пропускает объекты, уже поставленные в очередь или ожидающие повтора после ошибки.
        От повторной постановки защищает _full_load_queued. Захват объекта происходит при
        фактическом запуске выгрузки: пока объект ждёт в очереди, его могут выгружать другие
        процессы. Раньше захват при постановке в очередь блокировал такую возможность на всё
        время ожидания, хотя чтение объекта ещё не начиналось.
        """
        now = time.monotonic()
        for object_full_name in self.metadata.list_full_load_required():
            if object_full_name in self._full_load_queued:
                continue          # уже стоит в очереди или выполняется этим процессом
            retry_at = self._full_load_retry_at.get(object_full_name)
            if retry_at is not None and now < retry_at:
                logger.debug("Full load of %s is backing off for another %.0fs",
                             object_full_name, retry_at - now)
                continue
            self._full_load_queued.add(object_full_name)
            try:
                executor.submit(self._run_full_load, object_full_name)
            except Exception as exc:
                self._full_load_queued.discard(object_full_name)
                _log_failure(exc, 'Cannot dispatch full load of %s; will retry', object_full_name)

    @_load_mode_tag(LOAD_MODE_FULL)
    def _run_full_load(self, object_full_name: str) -> None:
        """Фоновая полная выгрузка одного объекта; на успехе фиксирует mark_full_loaded вместе с
        метриками прогона. При ошибке флаг full_load_is_required остаётся → ретрай на следующем
        цикле, а метрики не пишутся: они описывают завершённую выгрузку."""
        try:
            # skip_if_busy=False: занят объект или нет, решает сам full_load — он же и занимает.
            # Но нам этот случай надо отличить от «выгрузили, расхождений нет»: отметить объект
            # выгруженным, не выгрузив его, значит снять заказ и больше к нему не вернуться.
            self.full_load(object_full_name, skip_if_busy=False, record_completion=True,
                           _source='queue')
            self._full_load_retry_at.pop(object_full_name, None)
            self._full_load_delay.pop(object_full_name, None)
        except FullLoadBusy:
            # Тот же объект выгружает другой процесс или другое расписание. Заказ не снимаем:
            # выгрузка идёт, а отметит её тот, кто её делает.
            logger.debug("Full load of %s is already running elsewhere, skipping",
                         object_full_name)
            self._full_load_queued.discard(object_full_name)
            return
        except FullLoadStopped as stopped:
            # Не сбой: объект НЕ отмечаем выгруженным и метрик не пишем — они описывают
            # завершённый прогон. Заказ остаётся, после перезапуска выгрузка начнётся заново.
            logger.info("%s", stopped)
        except Exception as exc:
            delay = min(self._full_load_delay.get(object_full_name, FULL_LOAD_RETRY_DELAY)
                        * BACKOFF_FACTOR, DEFAULT_MAX_BACKOFF)
            self._full_load_delay[object_full_name] = delay
            self._full_load_retry_at[object_full_name] = time.monotonic() + delay
            _log_failure(exc, "Background full_load of %s failed, retry in %ss",
                         object_full_name, round(delay))
        finally:
            self._full_load_queued.discard(object_full_name)
