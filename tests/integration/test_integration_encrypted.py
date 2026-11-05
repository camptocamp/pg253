""" Integration test: encrypted backups """

# pylint: disable=duplicate-code

import sys
import re
import tempfile
from unittest.mock import patch
from gnupg import GPG

from pg253.app import run
from .conftest import (MockBlockingScheduler, SITE1, S3_PREFIX, fetch_metrics,
                      assert_global_metrics, assert_database_metrics, site_objects)


@patch.object(sys, 'argv', ['pg253'])
@patch('pg253.app.BlockingScheduler', wraps=MockBlockingScheduler)
def test_backup_databases_success_encrypted(_, s3_bucket, write_config, monkeypatch):
    """
    Validate the behavior of PG253 when executed for real,
    on existing PostgreSQL and S3 resources.

    The backups must be encrypted. The passphrase is given through an environment variable
    referenced in the configuration file.
    """
    monkeypatch.setenv('ENCRYPTION_PASSPHRASE', 'myencryptionpassphrase')
    write_config([SITE1], defaults={'exclude_databases': 'pguser|postgres|template.*',
                                    'encryption_passphrase': '${ENCRYPTION_PASSPHRASE}'})

    run()

    expected_dbs = ['application', 'big', 'data']
    metrics = fetch_metrics()
    assert_global_metrics(metrics)
    for database in expected_dbs:
        assert_database_metrics(metrics, 'site1', database, encrypted=True)

    objects = site_objects(s3_bucket, 'site1')
    assert len(objects) == len(expected_dbs)
    with tempfile.TemporaryDirectory() as tmpdirname:
        for obj, database in zip(objects, expected_dbs):
            pattern = re.compile(
                f"{S3_PREFIX}site1/postgres.{database}.[0-9]{{8}}-[0-9]{{4}}.dump.gpg$")
            assert pattern.match(obj.key)
            assert obj.size > 1000000 # Arbitrary value to ensure the object is not empty

            encrypted_backup_path = f"{tmpdirname}/{obj.key.replace('/', '_')}"
            decrypted_backup_path = encrypted_backup_path.replace('.gpg', '')
            s3_bucket.download_file(obj.key, encrypted_backup_path)
            with open(encrypted_backup_path, "rb") as input_file:
                GPG().decrypt_file(
                        input_file,
                        passphrase='myencryptionpassphrase',
                        output=decrypted_backup_path)

            with open(decrypted_backup_path, "rb") as backup_file:
                assert backup_file.read(5).decode('utf-8') == "PGDMP"
