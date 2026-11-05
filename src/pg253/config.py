""" This module loads and validates the YAML configuration file. """

import os
import re
from dataclasses import dataclass

import yaml


DEFAULT_SCHEDULE = '20 2 * * *'
DEFAULT_METRICS_PORT = 9352
DEFAULT_BUFFER_SIZE = 10 * 1024 * 1024
DEFAULT_EXCLUDE_DATABASES = '.*backup.*|postgres|rdsadmin|rdb|template.*'
DEFAULT_RETENTION_DAYS = 15
DEFAULT_CONNECT_TIMEOUT = 10

SITE_NAME_PATTERN = re.compile(r'^[A-Za-z0-9][A-Za-z0-9_-]*$')
ENV_REFERENCE = re.compile(r'\$\{([A-Za-z_][A-Za-z0-9_]*)\}')

GLOBAL_KEYS = {'schedule', 'metrics_port', 'buffer_size', 's3', 'defaults', 'sites'}
S3_KEYS = {'endpoint_url', 'region', 'bucket', 'access_key_id', 'secret_access_key', 'prefix'}
# Settings that can be defined in "defaults" and overridden by each site
SITE_SETTINGS_KEYS = {'exclude_databases', 'retention_days', 'backup_roles',
                      'encryption_passphrase', 'connect_timeout'}
SITE_CONNECTION_KEYS = {'name', 'host', 'port', 'user', 'password', 'database', 'sslmode'}


class ConfigError(ValueError):
    """ Raised when the configuration file is invalid. """


@dataclass
class S3Config:
    """ Object storage settings, shared by all sites. """

    bucket: str
    endpoint_url: str = None
    region: str = None
    access_key_id: str = None
    secret_access_key: str = None
    prefix: str = ''


@dataclass
class SiteConfig: # pylint: disable=too-many-instance-attributes
    """ Settings of a PostgreSQL cluster to backup (a "site"). """

    name: str
    host: str
    user: str
    port: int = 5432
    password: str = None
    database: str = 'postgres'
    sslmode: str = None
    exclude_databases: str = DEFAULT_EXCLUDE_DATABASES
    retention_days: int = DEFAULT_RETENTION_DAYS
    backup_roles: bool = False
    encryption_passphrase: str = ''
    connect_timeout: int = DEFAULT_CONNECT_TIMEOUT

    def pg_env(self):
        """
        Returns the environment used to run psql/pg_dump/pg_dumpall against this site.
        PG* variables inherited from the process are dropped so that nothing leaks
        from one site to another.
        """

        env = {k: v for k, v in os.environ.items() if not k.startswith('PG')}
        env['PGHOST'] = self.host
        env['PGPORT'] = str(self.port)
        env['PGUSER'] = self.user
        env['PGDATABASE'] = self.database
        env['PGCONNECT_TIMEOUT'] = str(self.connect_timeout)
        if self.password is not None:
            env['PGPASSWORD'] = self.password
        if self.sslmode is not None:
            env['PGSSLMODE'] = self.sslmode
        return env


@dataclass
class Config:
    """ Whole application configuration. """

    s3: S3Config
    sites: list[SiteConfig]
    schedule: str = DEFAULT_SCHEDULE
    metrics_port: int = DEFAULT_METRICS_PORT
    buffer_size: int = DEFAULT_BUFFER_SIZE


def _expand_env(value, where):
    """ Recursively replace ${VAR} references in string values by environment variables. """

    if isinstance(value, dict):
        return {k: _expand_env(v, f"{where}.{k}") for k, v in value.items()}
    if isinstance(value, list):
        return [_expand_env(v, f"{where}[{i}]") for i, v in enumerate(value)]
    if isinstance(value, str):
        def replace(match):
            name = match.group(1)
            if name not in os.environ:
                raise ConfigError(f"{where}: environment variable '{name}' is not defined")
            return os.environ[name]
        return ENV_REFERENCE.sub(replace, value)
    return value


def _mapping(value, where):
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise ConfigError(f"{where}: must be a mapping")
    # YAML null values are treated as "not set"
    return {k: v for k, v in value.items() if v is not None}


def _check_keys(data, allowed, where):
    unknown = set(data) - allowed
    if unknown:
        raise ConfigError(f"{where}: unknown key(s) {', '.join(sorted(unknown))}")


def _to_int(value, where):
    if isinstance(value, bool):
        raise ConfigError(f"{where}: must be an integer")
    try:
        return int(value)
    except (TypeError, ValueError) as e:
        raise ConfigError(f"{where}: must be an integer") from e


def _to_bool(value, where):
    if isinstance(value, bool):
        return value
    if isinstance(value, str) and value.lower() in ('true', 'false'):
        return value.lower() == 'true'
    raise ConfigError(f"{where}: must be a boolean")


def _to_str(value, where):
    if isinstance(value, (dict, list)):
        raise ConfigError(f"{where}: must be a string")
    return str(value)


def _site_settings(data, where):
    """ Convert the per-site overridable settings. """

    settings = {}
    for key in SITE_SETTINGS_KEYS & set(data):
        if key in ('retention_days', 'connect_timeout'):
            settings[key] = _to_int(data[key], f"{where}.{key}")
        elif key == 'backup_roles':
            settings[key] = _to_bool(data[key], f"{where}.{key}")
        else:
            settings[key] = _to_str(data[key], f"{where}.{key}")
    if 'exclude_databases' in settings:
        try:
            re.compile(settings['exclude_databases'])
        except re.error as e:
            raise ConfigError(f"{where}.exclude_databases: invalid regexp: {e}") from e
    return settings


def _parse_s3(data):
    data = _mapping(data, 's3')
    _check_keys(data, S3_KEYS, 's3')
    if 'bucket' not in data:
        raise ConfigError("s3.bucket: is required")
    s3 = S3Config(**{k: _to_str(v, f"s3.{k}") for k, v in data.items()})
    if s3.prefix and not s3.prefix.endswith('/'):
        s3.prefix += '/'
    return s3


def _parse_site(data, defaults, index):
    where = f"sites[{index}]"
    data = _mapping(data, where)
    _check_keys(data, SITE_CONNECTION_KEYS | SITE_SETTINGS_KEYS, where)
    for key in ('name', 'host', 'user'):
        if key not in data:
            raise ConfigError(f"{where}.{key}: is required")

    name = _to_str(data['name'], f"{where}.name")
    if not SITE_NAME_PATTERN.match(name):
        raise ConfigError(f"{where}.name: '{name}' must only contain letters, digits, '-' or '_'")
    where = f"sites[{name}]"

    kwargs = {k: _to_str(data[k], f"{where}.{k}")
              for k in SITE_CONNECTION_KEYS - {'port'} if k in data}
    if 'port' in data:
        kwargs['port'] = _to_int(data['port'], f"{where}.port")
    kwargs.update(defaults)
    kwargs.update(_site_settings(data, where))
    return SiteConfig(**kwargs)


def parse_config(raw):
    """ Build a Config object from the raw (already YAML decoded) content. """

    data = _expand_env(_mapping(raw, 'configuration'), 'configuration')
    _check_keys(data, GLOBAL_KEYS, 'configuration')

    defaults_data = _mapping(data.get('defaults'), 'defaults')
    _check_keys(defaults_data, SITE_SETTINGS_KEYS, 'defaults')
    defaults = _site_settings(defaults_data, 'defaults')

    sites_data = data.get('sites')
    if not isinstance(sites_data, list) or not sites_data:
        raise ConfigError("sites: at least one site must be defined")
    sites = [_parse_site(site, defaults, i) for i, site in enumerate(sites_data)]
    names = [site.name for site in sites]
    duplicates = sorted({name for name in names if names.count(name) > 1})
    if duplicates:
        raise ConfigError(f"sites: duplicated site name(s) {', '.join(duplicates)}")

    kwargs = {}
    if 'schedule' in data:
        kwargs['schedule'] = _to_str(data['schedule'], 'schedule')
    for key in ('metrics_port', 'buffer_size'):
        if key in data:
            kwargs[key] = _to_int(data[key], key)

    return Config(s3=_parse_s3(data.get('s3')), sites=sites, **kwargs)


def load_config(path):
    """ Load and validate the YAML configuration file. """

    try:
        with open(path, encoding='utf-8') as config_file:
            raw = yaml.safe_load(config_file)
    except OSError as e:
        raise ConfigError(f"Unable to read configuration file '{path}': {e}") from e
    except yaml.YAMLError as e:
        raise ConfigError(f"Invalid YAML in configuration file '{path}': {e}") from e
    return parse_config(raw)
