"""Module for testing the config module"""

import pytest

from pg253.config import ConfigError, parse_config, load_config, DEFAULT_EXCLUDE_DATABASES


def minimal(**overrides):
    """ Returns a minimal valid raw configuration. """
    raw = {
        's3': {'bucket': 'backups'},
        'sites': [{'name': 'site1', 'host': 'db1', 'user': 'admin'}],
    }
    raw.update(overrides)
    return raw


def test_minimal_config_defaults():
    """ Defaults are applied when settings are omitted. """
    config = parse_config(minimal())

    assert config.schedule == '20 2 * * *'
    assert config.metrics_port == 9352
    assert config.buffer_size == 10 * 1024 * 1024
    assert config.s3.prefix == ''
    site = config.sites[0]
    assert site.port == 5432
    assert site.database == 'postgres'
    assert site.exclude_databases == DEFAULT_EXCLUDE_DATABASES
    assert site.retention_days == 15
    assert site.backup_roles is False
    assert site.encryption_passphrase == ''


def test_defaults_are_overridden_per_site():
    """ Site settings override the "defaults" section. """
    config = parse_config(minimal(
        defaults={'retention_days': 30, 'backup_roles': True, 'exclude_databases': 'foo'},
        sites=[
            {'name': 'site1', 'host': 'db1', 'user': 'u'},
            {'name': 'site2', 'host': 'db2', 'user': 'u', 'retention_days': 7,
             'backup_roles': False},
        ]))

    assert config.sites[0].retention_days == 30
    assert config.sites[0].backup_roles is True
    assert config.sites[1].retention_days == 7
    assert config.sites[1].backup_roles is False
    assert config.sites[1].exclude_databases == 'foo'


def test_prefix_gets_trailing_slash():
    """ The S3 prefix is a directory: a trailing slash is added. """
    config = parse_config(minimal(s3={'bucket': 'b', 'prefix': 'pg253'}))
    assert config.s3.prefix == 'pg253/'


def test_env_references_are_expanded(monkeypatch):
    """ ${VAR} references are replaced by environment variables. """
    monkeypatch.setenv('SITE1_PASSWORD', 's3cr3t')
    monkeypatch.setenv('SITE1_PORT', '5433')
    config = parse_config(minimal(sites=[{
        'name': 'site1', 'host': 'db1', 'user': 'u',
        'password': '${SITE1_PASSWORD}', 'port': '${SITE1_PORT}'}]))

    assert config.sites[0].password == 's3cr3t'
    assert config.sites[0].port == 5433


def test_undefined_env_reference():
    """ A reference to an undefined variable is an error. """
    with pytest.raises(ConfigError, match='PG253_UNDEFINED_VARIABLE'):
        parse_config(minimal(sites=[{
            'name': 'site1', 'host': 'db1', 'user': 'u',
            'password': '${PG253_UNDEFINED_VARIABLE}'}]))


@pytest.mark.parametrize('raw, message', [
    ({'s3': {'bucket': 'b'}}, 'at least one site'),
    ({'s3': {'bucket': 'b'}, 'sites': []}, 'at least one site'),
    (minimal(s3={}), 's3.bucket'),
    (minimal(sites=[{'host': 'db1', 'user': 'u'}]), r'sites\[0\].name'),
    (minimal(sites=[{'name': 'site1', 'user': 'u'}]), 'host'),
    (minimal(sites=[{'name': 'site/1', 'host': 'db1', 'user': 'u'}]), 'must only contain'),
    (minimal(sites=[{'name': 'a', 'host': 'db1', 'user': 'u'},
                    {'name': 'a', 'host': 'db2', 'user': 'u'}]), 'duplicated'),
    (minimal(sites=[{'name': 'a', 'host': 'db1', 'user': 'u', 'hots': 'x'}]), 'unknown key'),
    (minimal(unknown=1), 'unknown key'),
    (minimal(defaults={'host': 'db'}), 'unknown key'),
    (minimal(defaults={'retention_days': 'abc'}), 'must be an integer'),
    (minimal(defaults={'backup_roles': 'yes'}), 'must be a boolean'),
    (minimal(defaults={'exclude_databases': '('}), 'invalid regexp'),
])
def test_invalid_config(raw, message):
    """ Invalid configurations are rejected with an explicit message. """
    with pytest.raises(ConfigError, match=message):
        parse_config(raw)


def test_load_config_file(tmp_path):
    """ Load a YAML file. """
    path = tmp_path / 'config.yml'
    path.write_text("""
schedule: "0 1 * * *"
s3:
  bucket: backups
  prefix:
sites:
  - name: site1
    host: db1
    user: admin
""", encoding='utf-8')
    config = load_config(path)
    assert config.schedule == '0 1 * * *'
    assert config.s3.prefix == ''
    assert config.sites[0].name == 'site1'


def test_load_config_missing_file(tmp_path):
    """ A missing file is a configuration error. """
    with pytest.raises(ConfigError, match='Unable to read'):
        load_config(tmp_path / 'missing.yml')


def test_pg_env_isolation(monkeypatch):
    """ Inherited PG* variables never leak into a site environment. """
    monkeypatch.setenv('PGPASSWORD', 'leaked')
    monkeypatch.setenv('PGSSLMODE', 'disable')
    config = parse_config(minimal(sites=[
        {'name': 'site1', 'host': 'db1', 'user': 'u', 'port': 5433, 'sslmode': 'require'}]))
    env = config.sites[0].pg_env()

    assert env['PGHOST'] == 'db1'
    assert env['PGPORT'] == '5433'
    assert env['PGUSER'] == 'u'
    assert env['PGDATABASE'] == 'postgres'
    assert env['PGSSLMODE'] == 'require'
    assert 'PGPASSWORD' not in env


def test_discovery_disabled_by_default():
    """ Discovery is disabled unless explicitly enabled. """
    config = parse_config(minimal())
    assert config.discovery.enabled is False


def test_discovery_allows_no_static_site():
    """ With discovery enabled, sites can all come from Kubernetes Secrets. """
    raw = minimal(discovery={'enabled': True, 'interval': 60})
    del raw['sites']
    config = parse_config(raw)
    assert not config.sites
    assert config.discovery.interval == 60
    assert config.discovery.label_selector == 'pg253.camptocamp.com/site=true'


@pytest.mark.parametrize('discovery, message', [
    ({'enabled': 'maybe'}, 'discovery.enabled'),
    ({'interval': 0}, 'discovery.interval'),
    ({'foo': 1}, 'unknown key'),
    ({'namespace': 'other'}, 'unknown key'),
])
def test_invalid_discovery(discovery, message):
    """ Invalid discovery settings are reported. """
    with pytest.raises(ConfigError, match=message):
        parse_config(minimal(discovery=discovery))
