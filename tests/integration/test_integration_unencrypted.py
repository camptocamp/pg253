""" Integration test: unencrypted backups """

# pylint: disable=duplicate-code

import sys
import re
import tempfile
from unittest.mock import patch

from pg253.app import run
from .conftest import (MockBlockingScheduler, SITE1, S3_PREFIX, fetch_metrics,
                      assert_global_metrics, assert_database_metrics, site_objects)


@patch.object(sys, 'argv', ['pg253'])
@patch('pg253.app.BlockingScheduler', wraps=MockBlockingScheduler)
def test_backup_databases_success_unencrypted(_, s3_bucket, write_config):
    """
    Validate the behavior of PG253 when executed for real,
    on existing PostgreSQL and S3 resources.

    The backups are stored unencrypted.
    """
    write_config([SITE1], defaults={'exclude_databases': 'pguser|postgres|template.*'})

    run()

    expected_dbs = ['application', 'big', 'data']
    metrics = fetch_metrics()
    assert_global_metrics(metrics)
    for database in expected_dbs:
        assert_database_metrics(metrics, 'site1', database, encrypted=False)

    objects = site_objects(s3_bucket, 'site1')
    assert len(objects) == len(expected_dbs)
    with tempfile.TemporaryDirectory() as tmpdirname:
        for obj, database in zip(objects, expected_dbs):
            pattern = re.compile(
                f"{S3_PREFIX}site1/postgres.{database}.[0-9]{{8}}-[0-9]{{4}}.dump$")
            assert pattern.match(obj.key)
            assert obj.size > 1000000 # Arbitrary value to ensure the object is not empty

            backup_path = f"{tmpdirname}/{obj.key.replace('/', '_')}"
            s3_bucket.download_file(obj.key, backup_path)
            with open(backup_path, "rb") as backup_file:
                assert backup_file.read(5).decode('utf-8') == "PGDMP"
