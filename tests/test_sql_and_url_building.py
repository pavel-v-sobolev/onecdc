"""SQL примеров витрин и URL запросов к 1С."""

import pytest

from config.handlers import (zakazy_klientov, zakazy_klientov_clickhouse, zakazy_klientov_grouped,
                             zakazy_klientov_grouped_clickhouse)
from onecdc.db_logs import _check_create_schema
from onecdc.replicator import _check_db_schema, _check_exchange_name


def test_the_shipped_examples_build_their_sql_the_same_way():
    """Примеры — то, что копируют, поэтому способ в них должен быть ровно тот же."""
    postgres_templates = [zakazy_klientov_clickhouse.REBUILD_BLOCKS_SQL,
                          zakazy_klientov_grouped_clickhouse.POSTGRES_MONTHS_SQL,
                          zakazy_klientov_grouped.PREVIOUS_GROUPS_SQL]
    for module in (zakazy_klientov, zakazy_klientov_grouped):
        postgres_templates.extend([module.POSTGRES_DDL, module.REBUILD_BLOCKS_SQL,
                                   module.REBUILD_SOURCE_SQL, module.INCREMENT_SOURCE_SQL])
        assert ':last_run_at' in module.INCREMENT_SOURCE_SQL

    for template in postgres_templates:
        sql = template.format(schema='example_schema')
        assert '"example_schema".' in sql, 'схема не подставлена'
        assert '{' not in sql, 'остался маркер или неудвоенная скобка'

    for module in (zakazy_klientov_clickhouse, zakazy_klientov_grouped_clickhouse):
        assert ':last_run_at' in module.INCREMENT_SOURCE_SQL
        for template in (module.REBUILD_SOURCE_SQL, module.INCREMENT_SOURCE_SQL):
            sql = template.format(source_database='onecdc_pg')
            assert '`onecdc_pg`.`AccumulationRegister_ZakazyKlientov`' in sql
            assert sql.lstrip().startswith(('SELECT', 'WITH'))
            assert '{' not in sql


@pytest.mark.parametrize("value", ['on"ecdc', 'one\ncdc', 'onecdc\t;', 'щ' * 32])
def test_a_schema_name_that_looks_like_a_mistake_is_refused(value):
    """
    Проверка про написание, а не про безопасность: значение с кавычкой или переводом строки — это
    почти всегда неразвёрнутая переменная окружения. А 32 кириллические буквы это 64 байта, и
    Postgres обрезал бы имя молча.
    """
    with pytest.raises(ValueError):
        _check_db_schema(value)


@pytest.mark.parametrize("value", ['onecdc', 'схема_1', '  onecdc  ', None, ''])
def test_a_normal_schema_name_passes(value):
    assert _check_db_schema(value) in ('onecdc', 'схема_1', None)


def test_every_path_to_the_database_checks_the_schema_name(db):
    with pytest.raises(ValueError, match="quotes"):
        _check_create_schema(db.engine, 'on"ecdc')


# --- CDC-31: имя плана обмена в URL ---

@pytest.mark.parametrize("name", ["A'B", 'A&B', 'A#B', 'A/B', 'A B', '1A', 'A-B'])
def test_a_plan_name_that_would_break_the_url_is_refused(name):
    """
    Имя уходит в URL внутрь вложенного литерала:
        DataExchangePoint='…/ExchangePlan_<имя>(guid'…')'&MessageNo=N
    Кавычка ломает литерал, «&» дописывает свой параметр, «#» отрезает всё после себя — включая
    MessageNo. Раньше запрещались только «/» и пробел, то есть перечень был дырявым по построению.
    """
    with pytest.raises(ValueError):
        _check_exchange_name(name)


@pytest.mark.parametrize("name", ['ДляODATA', 'План_1', 'A1', '_X'])
def test_a_normal_plan_name_passes(name):
    assert _check_exchange_name(name) == name


@pytest.mark.parametrize("name", [None, '', '   '])
def test_no_plan_name_means_full_loads_only(name):
    # Пустое имя больше не ошибка: так собирают репликатор, который только выгружает. Читать
    # изменения он откажется (см. test_config_validation), а конструктор не мешает.
    assert _check_exchange_name(name) == ''


def test_a_prefixed_plan_name_is_still_accepted():
    # Префикс снимается и только потом проверяется — иначе точка в «ПланОбмена.X» не прошла бы.
    assert _check_exchange_name('ПланОбмена.ДляODATA') == 'ДляODATA'
    assert _check_exchange_name('ExchangePlan_ДляODATA') == 'ДляODATA'


# --- $filter: две лямбды по набору записей ----------------------------------------------------

def test_two_record_set_lambdas_are_merged_into_one():
    """
    Регистр в режиме набора записей фильтруется лямбдой `RecordSet/any(r: …)`, и таких фильтров
    в одном запросе бывает два: окно обхода и период, заданный вызывающим. Каждый оборачивается
    сам по себе, потому что каждый бывает и единственным.

    Склеить их простым `and` нельзя — платформа отвечает 500. Измерено на живой демобазе
    бухгалтерии 20.10.2026: одна лямбда — 200, две через `and` — 500, оба условия внутри одной —
    200. До исправления `full_load` регистра бухгалтерии ЗА ПЕРИОД падал на первом же запросе.

    Слияние верно и по смыслу: `any(A and B)` — «есть запись, удовлетворяющая обоим условиям»,
    а два `any` означали бы «есть запись под A и есть запись под B», то есть разные записи.
    """
    from onecdc.replicator import _and_filters

    window = "RecordSet/any(r: r/Period ge datetime'2013-01-01T00:00:00')"
    period = "RecordSet/any(r: r/Period le datetime'2013-01-31T00:00:00')"

    merged = _and_filters(window, period)

    assert merged.count('RecordSet/any(') == 1, merged
    assert merged == ("RecordSet/any(r: r/Period ge datetime'2013-01-01T00:00:00'"
                      " and r/Period le datetime'2013-01-31T00:00:00')")


def test_a_single_lambda_is_left_as_it_was():
    """Один фильтр трогать незачем: оборачивать и разворачивать его заново — лишний риск."""
    from onecdc.replicator import _and_filters

    one = "RecordSet/any(r: r/Period ge datetime'2013-01-01T00:00:00')"

    assert _and_filters(one) == one
    assert _and_filters(None, one, '') == one


def test_a_flat_filter_keeps_its_place_next_to_the_lambda():
    """У объекта без набора записей фильтр плоский, и сливать его с лямбдой нельзя."""
    from onecdc.replicator import _and_filters

    flat = "Date ge datetime'2013-01-01T00:00:00'"
    a = "RecordSet/any(r: r/Period ge datetime'2013-01-01T00:00:00')"
    b = "RecordSet/any(r: r/Period le datetime'2013-01-31T00:00:00')"

    merged = _and_filters(flat, a, b)

    assert merged.startswith(flat + ' and '), merged
    assert merged.count('RecordSet/any(') == 1, merged
