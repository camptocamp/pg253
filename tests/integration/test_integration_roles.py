""" Integration test: roles backup """

import sys
import re
import tempfile
from unittest.mock import patch

from pg253.app import run
from .conftest import (MockBlockingScheduler, SITE1, S3_PREFIX, fetch_metrics,
                      assert_global_metrics, assert_database_metrics, site_objects)


@patch.object(sys, 'argv', ['pg253'])
@patch('pg253.app.BlockingScheduler', wraps=MockBlockingScheduler)
def test_backup_roles_success(_, s3_bucket, write_config):
    """
    Validate the behavior of PG253 when executed for real,
    on existing PostgreSQL and S3 resources.

    The roles are backed up.
    """
    write_config([dict(SITE1, backup_roles=True,
                       exclude_databases='pguser|postgres|template.*|big|application|data')])

    run()

    metrics = fetch_metrics()
    assert_global_metrics(metrics)
    assert_database_metrics(metrics, 'site1', 'pgroles', encrypted=False)

    objects = site_objects(s3_bucket, 'site1')
    assert len(objects) == 1
    obj = objects[0]
    assert re.match(f"{S3_PREFIX}site1/postgres.pgroles.[0-9]{{8}}-[0-9]{{4}}.dump$", obj.key)
    assert obj.size > 100 # Arbitrary value to ensure the object is not empty

    with tempfile.TemporaryDirectory() as tmpdirname:
        backup_path = f"{tmpdirname}/{obj.key.replace('/', '_')}"
        s3_bucket.download_file(obj.key, backup_path)
        with open(backup_path, "r", encoding='utf-8') as backup_file:
            content = backup_file.read()
            assert re.search('^-- PostgreSQL database cluster dump$', content, re.MULTILINE)
            assert re.search('^-- PostgreSQL database cluster dump complete$',
                             content, re.MULTILINE)
