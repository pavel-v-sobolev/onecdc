"""Проверка TLS на локальной OData-заглушке без внешней сети."""

import shutil
import ssl
import subprocess
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread

import pytest
import requests
from urllib3.exceptions import InsecureRequestWarning

from conftest import TEST_QUEUE_GUID
from onecdc import ChangeReader, DataReader, MetadataReader, Replicator
from onecdc.common_functions import verify_ssl_from_env


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path.startswith('/redirect/'):
            self.send_response(302)
            self.send_header('Location', '/other')
            self.end_headers()
            return
        self.send_response(200)
        self.end_headers()
        if self.path.endswith('/$metadata'):
            self.wfile.write(b'<edmx:Edmx><edmx:DataServices><Schema><EntityType Name="Catalog_X">'
                             b'<Key><PropertyRef Name="Ref_Key"/></Key><Property Name="Ref_Key" Type="Edm.Guid"/>'
                             b'</EntityType></Schema></edmx:DataServices></edmx:Edmx>')
        elif '/ExchangePlan_' in self.path.split('?')[0]:
            self.wfile.write(b'{"value": []}')
        else:
            self.wfile.write(b'<feed/>')

    do_POST = do_GET


@pytest.fixture(scope='module')
def https(tmp_path_factory):
    if not shutil.which('openssl'):
        pytest.skip('openssl is required for the local HTTPS fixture')
    folder = tmp_path_factory.mktemp('tls')
    cert, key = folder / 'CA.pem', folder / 'server.key'
    subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
                    '-subj', '/CN=localhost', '-addext', 'subjectAltName=IP:127.0.0.1',
                    '-keyout', str(key), '-out', str(cert)], check=True, capture_output=True)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(cert, key)
    with HTTPServer(('127.0.0.1', 0), Handler) as server:
        server.socket = ctx.wrap_socket(server.socket, server_side=True)
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f'https://127.0.0.1:{server.server_port}', str(cert)
        finally:
            server.shutdown()
            thread.join()


def test_https_verification(https, monkeypatch):
    url, cert = https
    monkeypatch.setenv('NO_PROXY', '127.0.0.1')
    metadata = MetadataReader(url, verify_ssl=cert)
    assert set(metadata._fetch_and_parse_metadata()) == {'Catalog_X'}
    strict = ChangeReader(url, 'E', TEST_QUEUE_GUID, metadata)
    trusted = ChangeReader(url, 'E', TEST_QUEUE_GUID, metadata, verify_ssl=cert)
    assert trusted.read_nodes() == []
    insecure = ChangeReader(url, 'E', TEST_QUEUE_GUID, metadata, verify_ssl=False)
    with pytest.warns(InsecureRequestWarning):
        assert insecure.read_nodes() == []
        insecure.notify_changes_received()
        monkeypatch.setattr(insecure, 'get_last_received_no', lambda: 0)
        insecure.read_changes()
        reader = DataReader(url, metadata, verify_ssl=False)
        assert reader._get_within_limit(url, 'test') == '<feed/>'
        assert reader.read_date_bound('Document_X', 'Date', newest=True) is None
    with pytest.raises(requests.exceptions.SSLError):
        strict.read_nodes()
    redirect = ChangeReader(url + '/redirect', 'E', TEST_QUEUE_GUID, metadata, verify_ssl=False)
    with pytest.warns(InsecureRequestWarning), pytest.raises(requests.HTTPError, match='redirect'):
        redirect.notify_changes_received()


@pytest.mark.parametrize('bad', [None, 0, 1, '', 'false', '/missing/ca.pem'])
def test_invalid_verify_ssl(bad):
    with pytest.raises(ValueError, match='verify_ssl'):
        MetadataReader('https://localhost', verify_ssl=bad)


def test_ssl_environment(monkeypatch, tmp_path):
    monkeypatch.delenv('ONECDC_VERIFY_SSL', raising=False)
    assert verify_ssl_from_env() is True
    pem = tmp_path / 'CA.pem'
    pem.touch()
    monkeypatch.setenv('ONECDC_VERIFY_SSL', str(pem))
    assert verify_ssl_from_env() == str(pem)
    monkeypatch.setenv('ONECDC_VERIFY_SSL', 'flase')
    with pytest.raises(SystemExit, match='ONECDC_VERIFY_SSL'):
        verify_ssl_from_env()


def test_replication_ssl(db, caplog):
    rep = Replicator('https://localhost/odata/standard.odata', None, db.engine,
                     exchange_name='E', queue_guid=TEST_QUEUE_GUID, db_schema=db.schema, verify_ssl=False)
    assert rep.metadata.verify_ssl is rep.changes.verify_ssl is False
    rep.close()
    assert caplog.text.count('SSL certificate verification is disabled') == 1