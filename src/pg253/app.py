""" This module manages the application's parameters and the backup jobs scheduling. """

import os
import signal
import argparse
import subprocess
import re
import logging
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger

from pg253.config import ConfigError, SiteConfig, load_config
from pg253.discovery import DiscoveryError, KubernetesClient, SecretDiscovery
from pg253.metrics import Metrics
from pg253.remote import S3Remote
from pg253.transfer import Transfer


DEFAULT_CONFIG_PATH = '/etc/pg253/config.yml'


@dataclass
class Site:
    """ A PostgreSQL cluster to backup, with its own "directory" on the remote storage. """

    config: SiteConfig
    remote: S3Remote
    metrics: Metrics
    buffer_size: int
    # True for a site declared by a Kubernetes Secret
    discovered: bool = False

    @property
    def name(self):
        """ Name of the site, used in the metrics and in the remote storage path. """
        return self.config.name

    def list_databases(self):
        """ Returns the list of databases to backup. """

        cmd = ['psql', '-qAtX', '-c', 'SELECT datname FROM pg_database']
        try:
            res = subprocess.run(cmd, capture_output=True, check=True, env=self.config.pg_env())
        except subprocess.CalledProcessError as e:
            raise RuntimeError(
                    f"Unable to retrieve database list: {e.stderr.decode('utf-8')}") from e
        dbs = [db for db in res.stdout.decode().strip().split("\n") if db]
        return [db for db in dbs if not re.search(self.config.exclude_databases, db)]

    def refresh_metrics(self):
        """ Fetch the remote backups of the site and update the metrics. """

        self.metrics.set_backups(self.name, self.remote.fetch_backups())

    def run(self):
        """
        Backup all databases of the site, then prune old backups.
        An unreachable site is skipped, a failing database doesn't stop the others.
        """

        site_ok = True
        try:
            databases = self.list_databases()
        except Exception as e: # pylint: disable=broad-exception-caught
            self.metrics.set_site_error(self.name, 1)
            logging.error("[%s] Site skipped, unable to list databases: %s", self.name, e)
            return

        self.backup(databases)

        try:
            self.prune()
        except Exception as e: # pylint: disable=broad-exception-caught
            site_ok = False
            logging.error("[%s] Error during pruning of old backups: %s", self.name, e)

        try:
            self.refresh_metrics()
        except Exception as e: # pylint: disable=broad-exception-caught
            site_ok = False
            logging.error("[%s] Error during refresh of backups metrics: %s", self.name, e)

        self.metrics.set_site_error(self.name, 0 if site_ok else 1)

    def backup(self, databases):
        """ For each database, create a PostgreSQL dump and upload it to S3. """

        transfer = Transfer(metrics=self.metrics,
                            buffer_size=self.buffer_size,
                            s3_remote=self.remote,
                            encryption_passphrase=self.config.encryption_passphrase,
                            site=self.name,
                            pg_env=self.config.pg_env())

        jobs = []
        if self.config.backup_roles:
            jobs.append(('pgroles', ['pg_dumpall', '--roles-only', '--no-role-passwords']))
        jobs += [(db, ['pg_dump', '-Fc', '-Z1', '-v', '-d', db]) for db in databases]

        for database, cmd in jobs:
            try:
                transfer.backup_database(database, cmd)
                self.metrics.set_error(self.name, database, 0)
            except Exception as e: # pylint: disable=broad-exception-caught
                self.metrics.set_error(self.name, database, 1)
                logging.error("[%s] Error during backup of '%s' : %s", self.name, database, e)

    def prune(self):
        """ Delete the backups older than the retention. """

        for backup in self.remote.fetch_backups():
            if backup.dt + timedelta(days=self.config.retention_days) < datetime.now():
                logging.info("[%s] Removing backup of '%s' at %s...",
                             self.name,
                             backup.database,
                             backup.dt)
                self.remote.delete_backup(backup)


@dataclass
class App:
    """ Core application's class: backups all the sites, one after the other. """

    sites: list[Site]
    metrics: Metrics = None
    # Discovery of sites from Kubernetes Secrets, disabled if None
    discovery: SecretDiscovery = None
    # Build a discovered Site from its configuration
    site_factory: Callable[[SiteConfig], Site] = None
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def resync(self, *_):
        """ Update the discovered sites. Skipped while a backup run is in progress. """

        if not self._lock.acquire(blocking=False): # pylint: disable=consider-using-with
            return
        try:
            self._resync()
        finally:
            self._lock.release()

    def _resync(self):
        """
        Replace the discovered sites by the ones currently declared by the Kubernetes
        Secrets. If the Kubernetes API is not reachable, the known sites are kept.
        Must be called with the lock held.
        """

        if self.discovery is None:
            return
        try:
            configs, errors = self.discovery.discover()
        except DiscoveryError as e:
            self.metrics.set_discovery_error(1)
            logging.error("Discovery failed, keeping the known sites: %s", e)
            return
        self.metrics.set_discovery_error(1 if errors else 0)

        known = {site.name: site for site in self.sites if site.discovered}
        discovered = []
        for config in configs:
            site = known.pop(config.name, None)
            if site is not None and site.config == config:
                discovered.append(site)
                continue
            logging.info("[%s] Site %s by discovery", config.name,
                         'added' if site is None else 'updated')
            site = self.site_factory(config)
            discovered.append(site)
            try:
                site.refresh_metrics()
            except Exception as e: # pylint: disable=broad-exception-caught
                logging.error("[%s] Unable to fetch remote backups: %s", site.name, e)
        for name in known:
            logging.info("[%s] Site removed by discovery, existing backups are kept", name)
            self.metrics.remove_site(name)

        self.sites = [site for site in self.sites if not site.discovered] + discovered

    def backup_all(self, *_):
        """ Backup all sites sequentially. A run is skipped if another one is in progress. """

        if not self._lock.acquire(blocking=False): # pylint: disable=consider-using-with
            logging.warning("A backup run is already in progress, skipping this one.")
            return
        try:
            self._resync()
            for site in self.sites:
                logging.info("[%s] Starting backup of site '%s'...", site.name, site.name)
                try:
                    site.run()
                except Exception: # pylint: disable=broad-exception-caught
                    logging.exception("[%s] Unexpected error during backup of site '%s'",
                                      site.name, site.name)
        finally:
            self._lock.release()

    def reload(self, *_):
        """ Update the discovered sites, then refresh the backups metrics. """

        self.resync()
        self.refresh_metrics()

    def refresh_metrics(self, *_):
        """ Refresh the backups metrics of all sites from the remote storage. """

        for site in self.sites:
            try:
                site.refresh_metrics()
            except Exception as e: # pylint: disable=broad-exception-caught
                logging.error("[%s] Unable to fetch remote backups: %s", site.name, e)


def build_args():
    """ Return parameters from the command line and the environment variables """

    parser = argparse.ArgumentParser()
    parser.add_argument(
            '--config',
            type=str,
            default=os.getenv('PG253_CONFIG', DEFAULT_CONFIG_PATH),
            help=f'Path to the YAML configuration file. Default to {DEFAULT_CONFIG_PATH}.')
    return parser.parse_args()


def run_in_thread(func):
    """ Returns a signal handler running func in a separate thread. """

    def handler(*_):
        threading.Thread(target=func, daemon=True).start()
    return handler


def run():
    """ Application's entry point """

    args = build_args()

    logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

    try:
        config = load_config(args.config)
    except ConfigError as e:
        raise SystemExit(f"Invalid configuration: {e}") from e

    logging.info("Connecting to the remote S3 endpoint...")
    s3_remote = S3Remote(
            endpoint_url=config.s3.endpoint_url,
            region_name=config.s3.region,
            access_key=config.s3.access_key_id,
            secret_key=config.s3.secret_access_key,
            bucket=config.s3.bucket,
            path_prefix=config.s3.prefix)

    logging.info("Setting up the Prometheus endpoint...")
    metrics = Metrics(config.metrics_port)

    def build_site(site_config, discovered=False):
        return Site(config=site_config,
                    remote=s3_remote.for_site(site_config.name),
                    metrics=metrics,
                    buffer_size=config.buffer_size,
                    discovered=discovered)

    discovery = None
    if config.discovery.enabled:
        try:
            discovery = SecretDiscovery(client=KubernetesClient(),
                                        label_selector=config.discovery.label_selector,
                                        defaults=config.defaults,
                                        reserved_names={site.name for site in config.sites})
        except DiscoveryError as e:
            raise SystemExit(f"Unable to set up the discovery: {e}") from e
        logging.info("Discovery of sites enabled: Secrets matching '%s' in namespace '%s'",
                     discovery.label_selector, discovery.namespace)

    app = App(sites=[build_site(site_config) for site_config in config.sites],
              metrics=metrics,
              discovery=discovery,
              site_factory=lambda site_config: build_site(site_config, discovered=True))

    app.refresh_metrics()
    app.resync()
    for site in app.sites:
        try:
            logging.info("[%s] Detected databases: %s", site.name, site.list_databases())
        except Exception as e: # pylint: disable=broad-exception-caught
            logging.warning("[%s] Site is not reachable: %s", site.name, e)

    logging.info("Starting scheduler...")
    # Start scheduler
    scheduler = BlockingScheduler()
    scheduler.add_job(app.backup_all, CronTrigger.from_crontab(config.schedule))
    if discovery is not None:
        scheduler.add_job(app.resync, IntervalTrigger(seconds=config.discovery.interval))

    # Setup some signal
    signal.signal(signal.SIGHUP, run_in_thread(app.reload))
    signal.signal(signal.SIGUSR1, run_in_thread(app.backup_all))
    try:
        scheduler.start()
    except (KeyboardInterrupt, SystemExit):
        scheduler.shutdown()
        metrics.shutdown()
