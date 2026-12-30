from uuid import UUID

import pytest
import requests

from onecdc.common_functions import ODataFormatError, ResponseTooLargeError, parse_odata, raise_for_status
from onecdc.data_reader import DataReader, _scalar_property_value
from onecdc.metadata_reader import MetadataReader, MetadataObject
from onecdc.change_reader import ChangeReader
from onecdc.replicator import _page_too_heavy, _read_page


def reply(monkeypatch, body, status=200):
    response = requests.Response()
    response.status_code = status
    response._content = body.encode()
    response._content_consumed = True
    monkeypatch.setattr(requests, 'get', lambda *a, **kw: response)
    return response


def edmx(*names):
    schemas = ''.join(f'<Schema><EntityType Name="Catalog_{name}"><Key><PropertyRef Name="Ref_Key"/></Key>'
                      '<Property Name="Ref_Key" Type="Edm.Guid"/></EntityType></Schema>' for name in names)
    return f'<edmx:Edmx><edmx:DataServices>{schemas}</edmx:DataServices></edmx:Edmx>'


@pytest.mark.parametrize('bad', ['<html/>', '<edmx:Edmx/>', edmx(), edmx('A', 'A').replace('Guid', 'String', 1)])
def test_snapshot_survives_bad_metadata(monkeypatch, bad):
    meta = MetadataReader('http://fake')
    reply(monkeypatch, edmx('A'))
    meta.get_metadata()
    old = meta.data
    reply(monkeypatch, bad)
    with pytest.raises(ODataFormatError):
        meta.get_metadata()
    assert meta.data is old


def test_multiple_schemas_and_limit(monkeypatch):
    meta = MetadataReader('http://fake')
    reply(monkeypatch, edmx('A', 'B'))
    meta.get_metadata()
    assert set(meta) == {'Catalog_A', 'Catalog_B'}
    meta.max_response_bytes = 12
    with pytest.raises(ResponseTooLargeError):
        meta.get_metadata()


def test_atom_alias_and_strings():
    body = ('<feed xmlns:a="http://www.w3.org/2005/Atom"><entry/><a:entry><a:content>'
            '<m:properties><d:Code> A </d:Code><d:Name m:type="Edm.String"/></m:properties>'
            '</a:content></a:entry></feed>')
    entries = parse_odata(body, 'feed', 'test', ('entry',))['entry']
    assert len(entries) == 2
    props = entries[1]['content']['m:properties']
    assert props['d:Code'] == ' A '
    assert _scalar_property_value(props['d:Name']) == (True, None)
    with pytest.raises(ODataFormatError):
        parse_odata('<feed><x:entry/></feed>', 'feed', 'test')


@pytest.mark.parametrize('record_set', [False, None, {'d:element': [{'d:LineNumber': '1'}]}])
def test_cdc_incomplete_recorder(record_set):
    name = 'InformationRegister_Test'
    key = {'Recorder': 'Guid', 'Recorder_Type': 'String', 'LineNumber': 'Int64'}
    meta = MetadataReader('http://fake')
    meta[name] = MetadataObject(name, key, key, object_key=['Recorder', 'Recorder_Type'])
    reader = ChangeReader('http://fake', 'Test', str(UUID(int=1)), meta)
    props = {'d:Recorder': str(UUID(int=2))}
    if record_set is not False:
        props['d:RecordSet'] = record_set
    reader.read_data_entries([{'category': {'@term': name}, 'content': {'m:properties': props}}])
    assert name in reader.failed_objects and name not in reader


@pytest.mark.parametrize('bad', ['<feed xmlns="urn:not-atom"/>', '<feed><error/></feed>',
                                 '<feed><other><entry/></other></feed>'])
def test_unrecognized_feed_is_not_an_empty_snapshot(bad):
    with pytest.raises(ODataFormatError):
        parse_odata(bad, 'feed', 'test')


def test_distinct_string_keys_and_explicit_null(monkeypatch):
    meta = MetadataReader('http://fake')
    name = 'InformationRegister_Test'
    meta[name] = MetadataObject(name, {'Code': 'String', 'Value': 'String'}, {'Code': 'String'})
    reader = DataReader('http://fake', meta)
    reader.full_load_target = name
    entries = ''.join(f'<entry><category term="{name}"/><content><m:properties>'
                      f'<d:Code>{code}</d:Code><d:Value m:type="Edm.String"/>'
                      '</m:properties></content></entry>' for code in (' A', 'A ', '  '))
    reply(monkeypatch, f'<feed>{entries}</feed>')
    assert reader.read_object(name, top=3, key_fields=['Code']) == 3
    assert reader[name].data['Code'] == [' A', 'A ', '  ']
    assert reader[name].data['Value'] == [None] * 3


def test_bound_limit(monkeypatch):
    reply(monkeypatch, '<feed/>')
    reader = DataReader('http://fake', MetadataReader('http://fake'), max_response_bytes=4)
    with pytest.raises(ResponseTooLargeError):
        reader.read_date_bound('Document_X', 'Date', newest=False)


def test_http_error_stops_after_excerpt(monkeypatch):
    response = reply(monkeypatch, '', 500)

    def chunks(chunk_size):
        assert chunk_size == 8192
        yield b'no space left on device'.ljust(8192)
        pytest.fail('read past diagnostic limit')

    response.iter_content = chunks
    with pytest.raises(requests.HTTPError) as err:
        raise_for_status(response)
    assert not _page_too_heavy(err.value)


@pytest.mark.parametrize('status', [502, 503, 504])
@pytest.mark.parametrize('persistent', [True, False])
def test_gateway_retry_is_bounded(monkeypatch, status, persistent):
    response = reply(monkeypatch, '', status)
    reader = DataReader('http://fake', MetadataReader('http://fake'))
    calls = []

    def read(name, top, skip):
        calls.append((top, skip))
        if persistent or len(calls) == 1:
            raise requests.HTTPError(response=response)
        return 1

    monkeypatch.setattr(reader, 'read_object', read)
    monkeypatch.setattr('onecdc.replicator.time.sleep', lambda _: None)
    if persistent:
        with pytest.raises(requests.HTTPError) as err:
            _read_page(reader, 'Catalog_X', top=10, skip=25)
        assert not _page_too_heavy(err.value)
    else:
        assert _read_page(reader, 'Catalog_X', top=10, skip=25) == 1
    assert calls == [(10, 25)] * (3 if persistent else 2)