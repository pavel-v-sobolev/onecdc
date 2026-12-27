"""
Распознавание пустой табличной части и создание записи о её очистке.

При записи табличной части DBWriter помечает исчезнувшие строки только у тех владельцев,
чьи Ref_Key присутствуют в поступивших данных. Поэтому для опустевшей части нужна фиктивная
запись с ключом владельца: без неё прежние строки останутся актуальными.

Проверяем четыре XML-представления пустоты. В сохранённых ответах 1С 8.5 встречается
m:type="Collection(...)"; xsi:nil, m:null и пустой элемент проверяются на искусственных данных.
Во всех случаях описание части в метаданных должно иметь приоритет перед формой значения:
часть обрабатывается отдельно и не превращается в обычную колонку владельца.
"""

import logging

import pytest
import xmltodict

from onecdc.data_reader import DataReader
from onecdc.metadata_reader import MetadataObject, MetadataReader

OWNER = "Document_X"
PART = "Document_X_Rows"
REF = "5e51e8e9-6821-11ec-a232-00155de3390c"


def _reader(part_in_metadata: bool = True) -> DataReader:
    metadata = MetadataReader(odata_url="http://fake")
    metadata[OWNER] = MetadataObject(OWNER, {"Ref_Key": "Guid", "DeletionMark": "Boolean"},
                                     {"Ref_Key": "Guid"})
    if part_in_metadata:
        metadata[PART] = MetadataObject(PART, {"Ref_Key": "Guid", "LineNumber": "Int64"},
                                        {"Ref_Key": "Guid", "LineNumber": "Int64"},
                                        object_key=["Ref_Key"], is_table_part=True)
    metadata.is_loaded = True
    # Поле вне метаданных иначе дёргает их перечитывание, а это сетевой запрос.
    metadata.get_metadata = lambda **kwargs: None
    reader = DataReader(odata_url="http://fake", metadata=metadata)
    reader.exchange_message_no = 7
    return reader


def _read(reader: DataReader, fragment: str) -> None:
    xml = (f'<m:properties xmlns:d="d" xmlns:m="m" xmlns:xsi="xsi">'
           f'<d:Ref_Key>{REF}</d:Ref_Key><d:DeletionMark>false</d:DeletionMark>'
           f'{fragment}</m:properties>')
    # force_list — как в боевом разборе (parse_odata): без него единственная строка части
    # приходит словарём, а не списком из одного, и разбор пошёл бы другим путём.
    properties = xmltodict.parse(xml, force_list=('d:element',))['m:properties']
    reader.read_data_entries([{"category": {"@term": f"StandardODATA.{OWNER}"},
                               "content": {"m:properties": properties}}])


EMPTY_FORMS = [
    pytest.param('<d:Rows m:type="Collection(StandardODATA.Document_X_Rows)"/>',
                 id='m:type=Collection — единственная форма в записанных ответах 8.5'),
    pytest.param('<d:Rows xsi:nil="true"/>', id='xsi:nil'),
    pytest.param('<d:Rows/>', id='пустой элемент'),
    pytest.param('<d:Rows m:null="true"/>', id='m:null'),
]


@pytest.mark.parametrize("fragment", EMPTY_FORMS)
def test_every_empty_form_leaves_a_tombstone(fragment):
    reader = _reader()

    _read(reader, fragment)

    assert reader[PART].data_length == 1, 'надгробия нет — старые строки части останутся живыми'
    assert reader[PART].data["is_deleted_or_empty"] == [True]
    assert [str(v) for v in reader[PART].data["Ref_Key"]] == [REF]


@pytest.mark.parametrize("fragment", EMPTY_FORMS)
def test_an_empty_table_part_never_becomes_a_column(fragment):
    """
    Обратная сторона: часть не должна протечь в колонку владельца.

    Пустой элемент `<d:Rows/>` после CDC-01 разбирается как пустой скаляр, и до починки он заводил
    владельцу колонку Rows — да ещё и перечитывал метаданные, не найдя её там.
    """
    reader = _reader()

    _read(reader, fragment)

    assert "Rows" not in reader[OWNER].data


def test_a_part_absent_from_metadata_is_still_recognised_by_its_shape():
    """
    Запасной путь: часть появилась между чтением метаданных и приходом пакета.

    Опознать её по имени тогда нечем — объекта в метаданных ещё нет. Форма `Collection(...)`
    узнаётся сама, как и раньше, а метаданные перечитываются по ходу разбора строк.
    """
    reader = _reader(part_in_metadata=False)
    # Так ведёт себя настоящее перечитывание: объект в метаданных появляется.
    def appear(**kwargs):
        reader.metadata[PART] = MetadataObject(PART, {"Ref_Key": "Guid", "LineNumber": "Int64"},
                                               {"Ref_Key": "Guid", "LineNumber": "Int64"},
                                               object_key=["Ref_Key"], is_table_part=True)
    reader.metadata.get_metadata = appear

    _read(reader, '<d:Rows m:type="Collection(StandardODATA.Document_X_Rows)">'
                  '<d:element><d:LineNumber>1</d:LineNumber></d:element></d:Rows>')

    assert reader[PART].data_length == 1
    assert "Rows" not in reader[OWNER].data


@pytest.mark.parametrize('body', ['invalid', '<d:unexpected/>',
    '<d:element><d:LineNumber>1</d:LineNumber></d:element>'
    '<d:element><d:LineNumber>bad</d:LineNumber></d:element>'])
def test_broken_part_is_neither_a_tombstone_nor_a_partial_group(body):
    reader = _reader()
    reader.full_load_target = OWNER
    _read(reader, f'<d:Rows>{body}</d:Rows>')
    assert OWNER in reader and PART not in reader
    assert reader.skipped_entries == 1 and not reader.incomplete_keys


def test_rows_of_a_non_empty_part_still_arrive(caplog):
    # Проверка, что починка не съела обычный случай.
    reader = _reader()

    with caplog.at_level(logging.WARNING):
        _read(reader, '<d:Rows m:type="Collection(StandardODATA.Document_X_Rows)">'
                      '<d:element><d:LineNumber>1</d:LineNumber></d:element>'
                      '<d:element><d:LineNumber>2</d:LineNumber></d:element></d:Rows>')

    assert reader[PART].data["LineNumber"] == [1, 2]
    assert reader[PART].data[ "is_deleted_or_empty"] == [False, False]
    assert [str(v) for v in reader[PART].data["Ref_Key"]] == [REF, REF]
