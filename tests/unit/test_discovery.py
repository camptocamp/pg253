"""Module for testing the discovery of sites from Kubernetes Secrets"""

import base64
import io
import json
from unittest.mock import MagicMock, patch

import pytest

from pg253.config import ConfigError, parse_site_secret
from pg253.discovery import DiscoveryError, KubernetesClient, SecretDiscovery


def make_secret(name, annotations=None, **data):
    """ Returns a Secret as returned by the Kubernetes API. """
    return {
        'metadata': {'name': name, 'annotations': annotations or {}},
        'data': {k: base64.b64encode(str(v).encode()).decode() for k, v in data.items()},
    }


def test_parse_site_secret():
    """ Connection keys, aliases and allowed settings are read from the Secret. """
    defaults = {'retention_days': 15, 'encryption_passphrase': 'global'}
    site = parse_site_secret(make_secret(
        'prod', host='db', port='5433', username='backup', password='p', dbname='app',
        sslmode='require', retention_days='30', exclude_databases='foo', uri='ignored'),
        defaults)

    assert site.name == 'prod'
    assert (site.host, site.port, site.user, site.password, site.database, site.sslmode) == \
        ('db', 5433, 'backup', 'p', 'app', 'require')
    assert site.retention_days == 30
    assert site.exclude_databases == 'foo'
    assert site.encryption_passphrase == 'global'


def test_parse_site_secret_name_annotation():
    """ The site name can be set with an annotation. """
    site = parse_site_secret(make_secret(
        'my-secret', {'pg253.camptocamp.com/site-name': 'other_name'}, host='db', user='u'), {})
    assert site.name == 'other_name'


def test_parse_site_secret_no_env_expansion(monkeypatch):
    """ ${VAR} references are not expanded in Secrets. """
    monkeypatch.setenv('S3_SECRET', 'leaked')
    site = parse_site_secret(make_secret('s', host='db', user='u', password='${S3_SECRET}'), {})
    assert site.password == '${S3_SECRET}'


@pytest.mark.parametrize('data, message', [
    ({'user': 'u'}, r'secret\[s\]\.host: is required'),
    ({'host': 'db', 'user': 'u', 'encryption_passphrase': 'x'}, 'not allowed'),
    ({'host': 'db', 'user': 'u', 'backup_roles': 'true'}, 'not allowed'),
    ({'host': 'db', 'user': 'u', 'connect_timeout': '1'}, 'not allowed'),
    ({'host': 'db', 'user': 'u', 'retention_days': '0'}, 'positive'),
    ({'host': 'db', 'user': 'u', 'port': 'abc'}, 'port: must be an integer'),
    ({'host': 'db', 'user': 'u', 'username': 'v'}, "can't be both defined"),
])
def test_parse_site_secret_invalid(data, message):
    """ Invalid Secrets are refused. """
    with pytest.raises(ConfigError, match=message):
        parse_site_secret(make_secret('s', **data), {})


def test_parse_site_secret_invalid_name():
    """ A Secret name with a dot is not a valid site name. """
    with pytest.raises(ConfigError, match='must only contain'):
        parse_site_secret(make_secret('a.b', host='db', user='u'), {})


def test_parse_site_secret_invalid_base64():
    """ Undecodable values are reported. """
    secret = {'metadata': {'name': 's'}, 'data': {'host': '!!!'}}
    with pytest.raises(ConfigError, match='unable to decode'):
        parse_site_secret(secret, {})


def test_discover_filters_invalid_and_duplicates():
    """ Invalid Secrets, reserved names and duplicated names are ignored. """
    client = MagicMock()
    client.pod_namespace.return_value = 'ns'
    client.list_secrets.return_value = [
        make_secret('ok', host='db', user='u'),
        make_secret('invalid', user='u'),
        make_secret('static', host='db', user='u'),
        make_secret('dup1', {'pg253.camptocamp.com/site-name': 'dup'}, host='db', user='u'),
        make_secret('dup2', {'pg253.camptocamp.com/site-name': 'dup'}, host='db', user='u'),
    ]
    discovery = SecretDiscovery(client=client, label_selector='l=v', defaults={},
                                reserved_names={'static'})

    sites, errors = discovery.discover()

    assert [site.name for site in sites] == ['ok']
    assert errors == 4
    client.list_secrets.assert_called_once_with('ns', 'l=v')


def test_discover_uses_pod_namespace():
    """ Secrets are read in the namespace of the pod. """
    client = MagicMock()
    client.pod_namespace.return_value = 'pod-ns'
    assert SecretDiscovery(client=client, label_selector='l', defaults={}).namespace == 'pod-ns'


@pytest.fixture(name='service_account')
def fixture_service_account(tmp_path):
    """ A fake ServiceAccount directory. """
    (tmp_path / 'token').write_text('tok\n')
    (tmp_path / 'namespace').write_text('backup')
    (tmp_path / 'ca.crt').write_text('')
    return tmp_path


def test_kubernetes_client_list_secrets(service_account, monkeypatch):
    """ Secrets are listed with the ServiceAccount token and the label selector. """
    monkeypatch.setenv('KUBERNETES_SERVICE_HOST', '10.0.0.1')
    monkeypatch.setenv('KUBERNETES_SERVICE_PORT', '6443')
    with patch('pg253.discovery.ssl.create_default_context'), \
            patch('pg253.discovery.urllib.request.urlopen') as urlopen:
        urlopen.return_value.__enter__.return_value = io.BytesIO(
            json.dumps({'items': [{'metadata': {'name': 's'}}]}).encode())
        client = KubernetesClient(service_account_dir=str(service_account))
        assert client.pod_namespace() == 'backup'
        assert client.list_secrets('backup', 'a/b=true') == [{'metadata': {'name': 's'}}]

    request = urlopen.call_args.args[0]
    assert request.full_url == \
        'https://10.0.0.1:6443/api/v1/namespaces/backup/secrets?labelSelector=a%2Fb%3Dtrue'
    assert request.get_header('Authorization') == 'Bearer tok'


def test_kubernetes_client_errors(service_account, monkeypatch):
    """ API errors are raised as DiscoveryError, and the client requires a pod. """
    monkeypatch.delenv('KUBERNETES_SERVICE_HOST', raising=False)
    with pytest.raises(DiscoveryError, match='KUBERNETES_SERVICE_HOST'):
        KubernetesClient(service_account_dir=str(service_account))

    with patch('pg253.discovery.ssl.create_default_context'), \
            patch('pg253.discovery.urllib.request.urlopen', side_effect=OSError('refused')):
        client = KubernetesClient(service_account_dir=str(service_account),
                                  api_url='https://k8s')
        with pytest.raises(DiscoveryError, match='refused'):
            client.list_secrets('ns', 'l')
