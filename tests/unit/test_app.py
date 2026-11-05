"""Module for testing the main module"""

import unittest.mock
from datetime import datetime, timedelta
from unittest.mock import patch, MagicMock
from prometheus_client import REGISTRY

from pg253.metrics import Metrics
from pg253.app import App
from pg253.remote import Backup


class MockingTransfer: # pylint: disable=too-few-public-methods
    """
    Mocking class for Transfer from pg253.transfer module.
    """

    backup_count: int

    def __init__(self, **_):
        pass

    def backup_database(self, database, _cmd):
        """ Don't launch backup but raise an exception. """
        if database == "app2":
            raise RuntimeError()

@patch('pg253.metrics.start_http_server', autospec=True, return_value=(None, None))
@patch('pg253.app.App.list_databases', autospec=True, return_value=["app1", "app2", "app3"])
@patch('pg253.app.Transfer', wraps=MockingTransfer)
def test_backup_error_continue(*_):

    """Ensure backup continue on other dbs on error"""
    mock_remote = MagicMock()
    m = Metrics(mock_remote, 9352)
    app = App(metrics=m, remote=None,
              exclude_dbs="", buffer_size=10000000,
              retention_days=15, encryption_passphrase="",
              backup_roles=True)

    with patch('pg253.app.logging.error') as mock_log_error:
        app.backup()
        mock_log_error.assert_called_once_with(
            "Error during backup of '%s' : %s", "app2", unittest.mock.ANY
        )


@patch('pg253.metrics.start_http_server', autospec=True, return_value=(None, None))
def test_prune_removes_backup_metric(_):
    """Ensure the metric of a pruned backup is removed"""
    old = Backup(database="app1", dt=datetime.now() - timedelta(days=30), size=10,
                 path="postgres.app1.old.dump", encrypted=False)
    mock_remote = MagicMock()
    mock_remote.fetch_backups.return_value = [old]
    m = Metrics(mock_remote, 9352)
    labels = {'database': 'app1', 'date': old.dt.strftime('%Y%m%d-%H%M'),
              'size': '10', 'encrypted': 'false'}
    assert REGISTRY.get_sample_value('pg253_backups', labels) == old.dt.timestamp()

    app = App(metrics=m, remote=mock_remote,
              exclude_dbs="", buffer_size=10000000,
              retention_days=15, encryption_passphrase="",
              backup_roles=False)
    mock_remote.delete_backup.side_effect = \
        lambda _: mock_remote.fetch_backups.configure_mock(return_value=[])
    app.prune()

    mock_remote.delete_backup.assert_called_once_with(old)
    assert REGISTRY.get_sample_value('pg253_backups', labels) is None
