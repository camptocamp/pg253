"""Module for testing the main module"""

import unittest.mock
from unittest.mock import patch, MagicMock
from prometheus_client import REGISTRY

from pg253.metrics import Metrics
from pg253.app import App, Site
from pg253.config import SiteConfig
from pg253.discovery import DiscoveryError


class MockingTransfer: # pylint: disable=too-few-public-methods
    """
    Mocking class for Transfer from pg253.transfer module.
    """

    calls = []

    def __init__(self, site, **_):
        self.site = site

    def backup_database(self, database, _cmd):
        """ Don't launch backup but raise an exception for "app2". """
        MockingTransfer.calls.append((self.site, database))
        if database == "app2":
            raise RuntimeError()


def make_site(name, metrics, backup_roles=False):
    """ Returns a Site with a mocked remote. """
    remote = MagicMock()
    remote.fetch_backups.return_value = []
    return Site(config=SiteConfig(name=name, host='db', user='u', backup_roles=backup_roles),
                remote=remote, metrics=metrics, buffer_size=10000000)


@patch('pg253.metrics.start_http_server', autospec=True, return_value=(None, None))
@patch('pg253.app.Transfer', wraps=MockingTransfer)
def test_backup_error_continue(*_):
    """Ensure backup continue on other dbs on error"""
    MockingTransfer.calls = []
    m = Metrics(9352)
    site = make_site('site1', m, backup_roles=True)

    with patch('pg253.app.logging.error') as mock_log_error:
        site.backup(["app1", "app2", "app3"])
        mock_log_error.assert_called_once_with(
            "[%s] Error during backup of '%s' : %s", "site1", "app2", unittest.mock.ANY
        )

    assert MockingTransfer.calls == [
        ('site1', 'pgroles'), ('site1', 'app1'), ('site1', 'app2'), ('site1', 'app3')]
    assert REGISTRY.get_sample_value('pg253_error', {'site': 'site1', 'database': 'app1'}) == 0
    assert REGISTRY.get_sample_value('pg253_error', {'site': 'site1', 'database': 'app2'}) == 1


@patch('pg253.metrics.start_http_server', autospec=True, return_value=(None, None))
@patch('pg253.app.Transfer', wraps=MockingTransfer)
def test_unreachable_site_is_skipped(*_):
    """Ensure an unreachable site doesn't prevent the backup of the next ones"""
    MockingTransfer.calls = []
    m = Metrics(9352)
    sites = [make_site('down', m), make_site('up', m)]
    remotes = [site.remote for site in sites]
    app = App(sites=sites)

    def list_databases(site):
        if site.name == 'down':
            raise RuntimeError("connection refused")
        return ['app1']

    with patch('pg253.app.Site.list_databases', autospec=True, side_effect=list_databases):
        app.backup_all()

    assert MockingTransfer.calls == [('up', 'app1')]
    remotes[0].fetch_backups.assert_not_called()
    remotes[1].fetch_backups.assert_called()
    assert REGISTRY.get_sample_value('pg253_site_error', {'site': 'down'}) == 1
    assert REGISTRY.get_sample_value('pg253_site_error', {'site': 'up'}) == 0


@patch('pg253.metrics.start_http_server', autospec=True, return_value=(None, None))
@patch('pg253.app.Transfer', wraps=MockingTransfer)
def test_prune_error_flags_site(*_):
    """Ensure a pruning error is reported at the site level and next sites still run"""
    MockingTransfer.calls = []
    m = Metrics(9352)
    sites = [make_site('site1', m), make_site('site2', m)]
    sites[0].remote.fetch_backups.side_effect = RuntimeError("S3 down")
    app = App(sites=sites)

    with patch('pg253.app.Site.list_databases', autospec=True, return_value=['app1']):
        app.backup_all()

    assert MockingTransfer.calls == [('site1', 'app1'), ('site2', 'app1')]
    assert REGISTRY.get_sample_value('pg253_site_error', {'site': 'site1'}) == 1
    assert REGISTRY.get_sample_value('pg253_site_error', {'site': 'site2'}) == 0


def test_backup_all_skipped_when_running():
    """Ensure two backup runs never overlap"""
    site = MagicMock()
    app = App(sites=[site])
    app._lock.acquire() # pylint: disable=protected-access,consider-using-with
    try:
        app.backup_all()
    finally:
        app._lock.release() # pylint: disable=protected-access
    site.run.assert_not_called()

    app.backup_all()
    site.run.assert_called_once()


def test_list_databases_uses_site_env():
    """Ensure psql is run with the environment of the site and exclusion is applied"""
    site = make_site('site1', MagicMock())
    site.config.exclude_databases = 'postgres|template.*'
    with patch('pg253.app.subprocess.run') as mock_run:
        mock_run.return_value.stdout = b"postgres\ntemplate1\napp1\napp2\n"
        assert site.list_databases() == ['app1', 'app2']
        assert mock_run.call_args.kwargs['env']['PGHOST'] == 'db'


@patch('pg253.metrics.start_http_server', autospec=True, return_value=(None, None))
def test_resync_adds_updates_and_removes_sites(_):
    """Discovered sites are added, updated and removed, static sites are kept"""
    m = Metrics(9352)
    static = make_site('static', m)
    discovery = MagicMock()
    factory = MagicMock(side_effect=lambda config: Site(
        config=config, remote=MagicMock(fetch_backups=MagicMock(return_value=[])),
        metrics=m, buffer_size=1, discovered=True))
    app = App(sites=[static], metrics=m, discovery=discovery, site_factory=factory)

    discovery.discover.return_value = (
        [SiteConfig(name='a', host='db', user='u'), SiteConfig(name='b', host='db', user='u')], 0)
    app.resync()
    assert [site.name for site in app.sites] == ['static', 'a', 'b']
    site_a = app.sites[1]
    m.set_site_error('b', 0)
    assert REGISTRY.get_sample_value('pg253_discovery_error') == 0

    discovery.discover.return_value = (
        [SiteConfig(name='a', host='db', user='u'), SiteConfig(name='c', host='db2', user='u')], 1)
    app.resync()
    assert [site.name for site in app.sites] == ['static', 'a', 'c']
    assert app.sites[1] is site_a  # unchanged site is kept as is
    assert REGISTRY.get_sample_value('pg253_site_error', {'site': 'b'}) is None
    assert REGISTRY.get_sample_value('pg253_discovery_error') == 1
    assert factory.call_count == 3


@patch('pg253.metrics.start_http_server', autospec=True, return_value=(None, None))
def test_resync_keeps_sites_when_api_fails(_):
    """Known sites are kept if the Kubernetes API is not reachable"""
    m = Metrics(9352)
    site = make_site('a', m)
    site.discovered = True
    discovery = MagicMock()
    discovery.discover.side_effect = DiscoveryError("timeout")
    app = App(sites=[site], metrics=m, discovery=discovery, site_factory=MagicMock())

    app.resync()

    assert app.sites == [site]
    assert REGISTRY.get_sample_value('pg253_discovery_error') == 1


def test_backup_all_resyncs_first():
    """A backup run starts by updating the discovered sites"""
    new_site = MagicMock(discovered=True)
    new_site.name = 'new'
    discovery = MagicMock()
    discovery.discover.return_value = ([SiteConfig(name='new', host='db', user='u')], 0)
    app = App(sites=[], metrics=MagicMock(), discovery=discovery,
              site_factory=MagicMock(return_value=new_site))

    app.backup_all()

    new_site.run.assert_called_once()
