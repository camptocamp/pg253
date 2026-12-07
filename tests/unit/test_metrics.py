"""Module for testing the metrics module"""

from datetime import datetime, timedelta
from unittest.mock import patch
from prometheus_client import REGISTRY

from pg253.metrics import Metrics
from pg253.remote import Backup


def make_backup(database, dt, encrypted=False, size=10):
    """ Returns a Backup object. """
    return Backup(database=database, dt=dt, size=size, path="", encrypted=encrypted)


@patch('pg253.metrics.start_http_server', autospec=True, return_value=(None, None))
def test_set_backups_ok(_):
    """First and last backups are computed per site and database"""
    now = datetime.now()
    older = now - timedelta(days=1)

    m = Metrics(9352)
    m.set_backups('site1', [make_backup('foo', now), make_backup('foo', older)])

    labels = {'site': 'site1', 'database': 'foo'}
    assert REGISTRY.get_sample_value('pg253_first_backup', labels) == older.timestamp()
    assert REGISTRY.get_sample_value('pg253_last_backup', labels) == now.timestamp()


@patch('pg253.metrics.start_http_server', autospec=True, return_value=(None, None))
def test_sites_are_isolated(_):
    """Same database name on two sites gives two distinct series"""
    now = datetime.now()
    older = now - timedelta(days=1)

    m = Metrics(9352)
    m.set_backups('site1', [make_backup('app', now)])
    m.set_backups('site2', [make_backup('app', older)])

    assert REGISTRY.get_sample_value(
        'pg253_last_backup', {'site': 'site1', 'database': 'app'}) == now.timestamp()
    assert REGISTRY.get_sample_value(
        'pg253_last_backup', {'site': 'site2', 'database': 'app'}) == older.timestamp()

    # Refreshing a site doesn't touch the other ones
    m.set_backups('site1', [])
    assert REGISTRY.get_sample_value(
        'pg253_last_backup', {'site': 'site1', 'database': 'app'}) is None
    assert REGISTRY.get_sample_value(
        'pg253_last_backup', {'site': 'site2', 'database': 'app'}) == older.timestamp()


@patch('pg253.metrics.start_http_server', autospec=True, return_value=(None, None))
def test_backups_removed(_):
    """Metrics of removed backups disappear"""
    now = datetime.now()
    m = Metrics(9352)
    m.set_backups('site1', [make_backup('foo', now)])

    backup_labels = {'site': 'site1', 'database': 'foo',
                     'date': now.strftime('%Y%m%d-%H%M'), 'size': '10', 'encrypted': 'false'}
    assert REGISTRY.get_sample_value('pg253_backups', backup_labels) == now.timestamp()

    m.set_backups('site1', [])

    labels = {'site': 'site1', 'database': 'foo'}
    assert REGISTRY.get_sample_value('pg253_backups', backup_labels) is None
    assert REGISTRY.get_sample_value('pg253_first_backup', labels) is None
    assert REGISTRY.get_sample_value('pg253_last_backup', labels) is None


@patch('pg253.metrics.start_http_server', autospec=True, return_value=(None, None))
def test_no_backup(_):
    """No metric when no backup exists"""
    m = Metrics(9352)
    m.set_backups('site1', [])

    labels = {'site': 'site1', 'database': 'foo'}
    assert REGISTRY.get_sample_value('pg253_first_backup', labels) is None
    assert REGISTRY.get_sample_value('pg253_last_backup', labels) is None


@patch('pg253.metrics.start_http_server', autospec=True, return_value=(None, None))
def test_add_backup_encrypted(_):
    """Metrics contain information regarding the backups encryption"""
    older = datetime.now() - timedelta(days=1)
    now = datetime.now()
    m = Metrics(9352)
    m.set_backups('site1', [make_backup('foo', older)])
    m.add_backup('site1', make_backup('foo', now, encrypted=True))

    metric_labels = {
        'site': 'site1',
        'database': 'foo',
        'date': now.strftime('%Y%m%d-%H%M'),
        'size': '10',
        'encrypted': 'true',
    }
    assert REGISTRY.get_sample_value('pg253_backups', metric_labels) == now.timestamp()
    labels = {'site': 'site1', 'database': 'foo'}
    assert REGISTRY.get_sample_value('pg253_first_backup', labels) == older.timestamp()
    assert REGISTRY.get_sample_value('pg253_last_backup', labels) == now.timestamp()


@patch('pg253.metrics.start_http_server', autospec=True, return_value=(None, None))
def test_remove_site(_):
    """All series of a removed site disappear, other sites are untouched"""
    now = datetime.now()
    m = Metrics(9352)
    for site in ('site1', 'site2'):
        m.set_backups(site, [make_backup('app', now)])
        m.set_error(site, 'app', 0)
        m.set_site_error(site, 0)

    m.remove_site('site1')

    assert REGISTRY.get_sample_value('pg253_last_backup', {'site': 'site1', 'database': 'app'}) \
        is None
    assert REGISTRY.get_sample_value('pg253_error', {'site': 'site1', 'database': 'app'}) is None
    assert REGISTRY.get_sample_value('pg253_site_error', {'site': 'site1'}) is None
    assert REGISTRY.get_sample_value('pg253_site_error', {'site': 'site2'}) == 0
    # A re-added site starts from scratch
    m.set_backups('site1', [make_backup('app', now)])
    assert REGISTRY.get_sample_value('pg253_last_backup', {'site': 'site1', 'database': 'app'}) \
        == now.timestamp()
