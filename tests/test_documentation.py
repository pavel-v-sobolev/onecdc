"""
Проверки соответствия документации публичному API.

Проверяются сигнатуры, имена и примеры настройки. Эти тесты появились после случая, когда
порядок и состав параметров конструктора `Replicator` изменились, а README_API продолжал
показывать старую сигнатуру (CDC-38).
"""

import inspect
import re
from pathlib import Path

import pytest

import onecdc
from onecdc import FullLoadCron, Replicator
from onecdc.replicator import FullLoadBusy

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / 'src' / 'onecdc'

# Что удалено и больше не должно описываться как действующее. CHANGELOG и разбор аудита не
# считаем — там это история, и она обязана остаться.
REMOVED = ('read_by_key', '_recheck_batch', '_still_in_1c', 'is_entity_absent',
           '_supports_keyset', '_keyset_filter', '_period_partitions',
           'DB_NOW_WITHOUT_TIMEZONE', 'read_accounting_register', 'HandlerLoop',
           'WriteTracker', 'onecdc_handlers', 'onecdc_writes_in_process')
HISTORY_IS_FINE = {'CHANGELOG.md', 'PLAN.md', 'audit_status_0.2.1.md'}

# Механизм, у которого не осталось имени в коде: перепроверку кандидатов на пометку убрали вместе
# с её методами, а рассказ о ней остался в семи местах — и по именам его было не поймать.
REMOVED_PHRASES = (r'перепроверк\w* кандидат', r'фаз\w* перепроверк')


def _documented_signature(text: str, cls: str) -> list[str]:
    """Имена параметров из блока ```python Cls( … ) ``` в документации."""
    block = re.search(rf'```python\n{cls}\((.*?)\n\)\n```', text, re.S)
    assert block, f'в README_API нет блока с сигнатурой {cls}'
    return re.findall(r'^ {4}(\w+)[ \t]*[:,=]', block.group(1), re.M)


@pytest.mark.parametrize("cls", [Replicator, FullLoadCron])
def test_the_documented_constructor_matches_the_code(cls):
    documented = _documented_signature((ROOT / 'README_API.md').read_text(), cls.__name__)
    actual = [name for name in inspect.signature(cls.__init__).parameters if name != 'self']

    assert documented == actual, 'порядок и состав параметров разошлись с кодом'


def _assert_hover_args(api):
    # IDE получает описание конструктора из docstring класса, а не из комментариев
    # внутри сигнатуры. Проверяем собственный docstring, не унаследованный от базового типа.
    doc = inspect.cleandoc(api.__doc__ or '')
    section = re.search(r'^Args:\n((?:^[ \t]+\S.*\n?)*)', doc, re.M)
    actual = re.findall(r'^    (\w+):[ \t]+\S', section.group(1), re.M) if section else []
    expected = [name for name in inspect.signature(api).parameters if name != 'self']
    assert doc, api.__qualname__
    assert actual == expected, api.__qualname__


@pytest.mark.parametrize('name', [
    name for name in onecdc.__all__
    if inspect.isclass(api := getattr(onecdc, name)) and api.__module__.startswith('onecdc.')
])
def test_exported_classes_document_all_constructor_arguments_for_hover(name):
    _assert_hover_args(getattr(onecdc, name))


def test_documented_full_load_exception_has_constructor_help():
    _assert_hover_args(FullLoadBusy)


@pytest.mark.parametrize('method', [
    method for cls in (Replicator, FullLoadCron)
    for name, method in inspect.getmembers(cls, inspect.isfunction)
    if not name.startswith('_')
], ids=lambda method: method.__qualname__)
def test_runner_methods_document_all_arguments_for_hover(method):
    _assert_hover_args(method)


def test_documented_methods_exist_with_the_documented_parameters():
    """
    В справочнике методы подписаны параметрами. Параметр, которого нет, — обещание, за которым
    пользователь придёт с TypeError.

    Сверяем со всеми публичными классами сразу: `run_forever` есть у обоих, и какой из них описывает
    конкретная строка справочника, из текста не вывести. Ошибка — параметр, которого нет ни у
    одного.
    """
    text = (ROOT / 'README_API.md').read_text()
    known: dict[str, set[str]] = {}
    for cls in (Replicator, FullLoadCron):
        for name, member in inspect.getmembers(cls, inspect.isfunction):
            if not name.startswith('_'):
                known.setdefault(name, set()).update(
                    set(inspect.signature(member).parameters) - {'self'})

    for method, mention in re.findall(r'`(\w+)\(([^`]*)\)`', text):
        if method not in known:
            continue
        for parameter in re.findall(r'(\w+)=', mention):
            assert parameter in known[method], \
                f'{method}: параметра {parameter} нет ни у одного класса'


def test_the_released_version_is_written_down():
    """
    Версия пакета и верхний раздел CHANGELOG обязаны совпадать, и раздел не может остаться
    «Unreleased» у выпущенной версии. Разошлись молча: pyproject ушёл на 0.2.1 и дальше, а
    CHANGELOG год показывал «[0.2.0] — Unreleased», хотя обе 0.2.x уже лежали на PyPI.
    """
    version = re.search(r'^version = "([^"]+)"',
                        (ROOT / 'pyproject.toml').read_text(), re.M)
    assert version, 'в pyproject нет версии'
    heading = re.search(r'^## \[([^\]]+)\] — (.+)$', (ROOT / 'CHANGELOG.md').read_text(), re.M)
    assert heading, 'в CHANGELOG нет ни одного раздела версии'

    assert heading.group(1) == version.group(1), 'верхний раздел CHANGELOG — не эта версия'
    assert 'nreleased' not in heading.group(2), 'у выпущенной версии должна стоять дата'


def test_the_readme_engine_example_caps_the_pool():
    """
    Пример из README копируют первым. Один `pool_size` без `max_overflow` — это молча до
    пятнадцати соединений на процесс вместо заявленных (CDC-40), а без `pool_pre_ping` первый
    запрос после ночного простоя падает.
    """
    example = re.search(r'```python\n(from sqlalchemy import create_engine.*?)```',
                        (ROOT / 'README.md').read_text(), re.S)
    assert example, 'в README нет примера сборки репликатора'

    for parameter in ('pool_size', 'max_overflow', 'pool_pre_ping'):
        assert parameter in example.group(1), f'{parameter} пропал из примера'


def test_the_docs_do_not_describe_removed_machinery():
    """
    Удалённый механизм, описанный как действующий, хуже отсутствия описания: по нему принимают
    решения. Историю в CHANGELOG и в разборе аудита это не трогает.
    """
    offenders = []
    for path in list(ROOT.glob('*.md')) + list(SRC.glob('*.py')):
        if path.name in HISTORY_IS_FINE:
            continue
        text = path.read_text()
        for name in REMOVED:
            for number, line in enumerate(text.splitlines(), 1):
                # Упоминание в прошедшем времени законно: «раньше здесь было …».
                if name in line and not re.search(r'раньше|прежде|больше не|удал|ушл', line, re.I):
                    offenders.append(f'{path.name}:{number}: {name}')
        for phrase in REMOVED_PHRASES:
            for number, line in enumerate(text.splitlines(), 1):
                if re.search(phrase, line, re.I) and not re.search(
                        r'раньше|прежде|больше не|удал|ушл|нет|не пробуем', line, re.I):
                    offenders.append(f'{path.name}:{number}: {phrase}')

    assert offenders == [], offenders
