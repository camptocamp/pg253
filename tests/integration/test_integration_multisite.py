""" Integration test: several sites, one of them unreachable """

import sys
import re
from unittest.mock import patch

from pg253.app import run
from .conftest import (MockBlockingScheduler, SITE1, SITE2, S3_PREFIX, fetch_metrics,
                      assert_metric, assert_database_metrics, site_objects)


@patch.object(sys, 'argv', ['pg253'])
@patch('pg253.app.BlockingScheduler', wraps=MockBlockingScheduler)
def test_backup_multiple_sites(_, s3_bucket, write_config):
    """
    Validate that:
    - an unreachable site is skipped and reported, without blocking the other sites,
    - each site has its own directory on the object storage,
    - databases with the same name on two sites don't collide.
    """
    write_config([
        {'name': 'down', 'host': '127.0.0.1', 'port': 1, 'user': 'pguser', 'password': 'x'},
        dict(SITE1, exclude_databases='pguser|postgres|template.*|big|data'),
        SITE2,
    ], defaults={'exclude_databases': 'pguser|postgres|template.*'})

    run()

    metrics = fetch_metrics()
    assert_metric(metrics, 'pg253_site_error{site="down"} 1.0')
    assert_metric(metrics, 'pg253_site_error{site="site1"} 0.0')
    assert_metric(metrics, 'pg253_site_error{site="site2"} 0.0')
    for site, database in [('site1', 'application'), ('site2', 'application'),
                           ('site2', 'inventory')]:
        assert_database_metrics(metrics, site, database, encrypted=False)

    assert not site_objects(s3_bucket, 'down')
    site1 = [o.key for o in site_objects(s3_bucket, 'site1')]
    site2 = [o.key for o in site_objects(s3_bucket, 'site2')]
    assert len(site1) == 1
    assert re.match(f"{S3_PREFIX}site1/postgres.application.[0-9]{{8}}-[0-9]{{4}}.dump$",
                    site1[0])
    assert len(site2) == 2
    assert re.match(f"{S3_PREFIX}site2/postgres.application.[0-9]{{8}}-[0-9]{{4}}.dump$",
                    site2[0])
    assert re.match(f"{S3_PREFIX}site2/postgres.inventory.[0-9]{{8}}-[0-9]{{4}}.dump$",
                    site2[1])
