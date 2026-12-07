""" Shared fixtures and helpers for the integration tests """

import re
import pytest
import boto3
import requests
import yaml


S3_PREFIX = 'pg253-integration-tests/'
S3_CONFIG = {
    'endpoint_url': 'http://127.0.0.1:3900',
    'region': 'garage',
    'bucket': 'pgbackups',
    'access_key_id': 'GK3515373e4c851ebaad366558',
    'secret_access_key': '7d37d093435a41f2aab8f13c19ba067d9776c90215f56614adad6ece597dbb34',
    'prefix': S3_PREFIX,
}
SITE1 = {'name': 'site1', 'host': '127.0.0.1', 'port': 5432, 'user': 'pguser',
         'password': 'pgpass'}
SITE2 = {'name': 'site2', 'host': '127.0.0.1', 'port': 5433, 'user': 'pguser',
         'password': 'pgpass'}


class MockBlockingScheduler:
    """
    Mocking class for BlockScheduler from apscheduler's module.
    """

    def __init__(self):
        self.func = None

    def add_job(self, *args, **_):
        """ Disable the default add_job method and retrieve the function to execute. """
        self.func = args[0]

    def start(self):
        """ Replace the default start method and execute the function given in add_job. """
        self.func()


@pytest.fixture(name='s3_bucket')
def fixture_s3_bucket():
    """ Returns the test bucket, cleaned up after the test. """
    s3 = boto3.resource(
            's3',
            endpoint_url=S3_CONFIG['endpoint_url'],
            region_name=S3_CONFIG['region'],
            aws_access_key_id=S3_CONFIG['access_key_id'],
            aws_secret_access_key=S3_CONFIG['secret_access_key'])
    bucket = s3.Bucket(S3_CONFIG['bucket'])
    bucket.objects.filter(Prefix=S3_PREFIX).delete()
    yield bucket
    bucket.objects.filter(Prefix=S3_PREFIX).delete()


@pytest.fixture(name='write_config')
def fixture_write_config(tmp_path, monkeypatch):
    """ Returns a function writing the configuration file and pointing PG253 to it. """
    def write(sites, defaults=None):
        path = tmp_path / 'config.yml'
        path.write_text(yaml.safe_dump({
            'schedule': '* * * * *',
            's3': S3_CONFIG,
            'defaults': defaults or {},
            'sites': sites,
        }), encoding='utf-8')
        monkeypatch.setenv('PG253_CONFIG', str(path))
        return path
    return write


def fetch_metrics():
    """ Returns the content of the Prometheus endpoint. """
    r = requests.get('http://127.0.0.1:9352/metrics', timeout=5)
    assert r.status_code == 200
    return r.text


def assert_metric(text, pattern):
    """ Assert a metric line matching the pattern exists. """
    assert re.search(f'^{pattern}( .*)?$', text, re.MULTILINE), f"Metric not found: {pattern}"


def assert_database_metrics(text, site, database, encrypted):
    """ Assert all per-database metrics exist for a site and database. """
    labels = f'database="{database}",site="{site}"'
    for name in ('current_bytes_read', 'current_bytes_write', 'part_count', 'first_backup',
                 'last_backup', 'backup_duration'):
        assert_metric(text, f'pg253_{name}{{{labels}}}')
    assert_metric(text, f'pg253_error{{{labels}}}')
    assert_metric(text, (f'pg253_backups{{database="{database}",date="[0-9]{{8}}-[0-9]{{4}}",'
                         f'encrypted="{str(encrypted).lower()}",site="{site}",size="[0-9]+"}}'))


def assert_global_metrics(text):
    """ Assert the global metrics exist. """
    for name in ('total_bytes_read_total', 'total_bytes_read_created',
                 'total_bytes_write_total', 'total_bytes_write_created'):
        assert_metric(text, f'pg253_{name}')


def site_objects(s3_bucket, site):
    """ Returns the objects stored in the directory of a site, sorted by key. """
    return sorted(s3_bucket.objects.filter(Prefix=f"{S3_PREFIX}{site}/"), key=lambda o: o.key)
