""" Module managing the Prometheus metrics collection. """

from prometheus_client import start_http_server
from prometheus_client import Gauge, Counter

from pg253.remote import DATETIME_FORMAT


class Metrics: # pylint: disable=too-many-instance-attributes
    """ Contains all Prometheus metrics and starts the exporter. """

    def __init__(self, exporter_port):
        # Known backups, per site
        self._backups = {}

        # Start and configure prometheus exporter
        self.server, self.server_thread = start_http_server(int(exporter_port))

        self.total_bytes_read = (
            Counter('pg253_total_bytes_read',
                    'Total bytes reads from input'))
        self.current_bytes_read = (
            Gauge('pg253_current_bytes_read',
                  'Bytes reads from input for current transfer',
                  ['site', 'database']))
        self.total_bytes_write = (
            Counter('pg253_total_bytes_write',
                    'Total bytes uploaded to object storage'))
        self.current_bytes_write = (
            Gauge('pg253_current_bytes_write',
                  'Bytes uploaded to object storage for current transfer',
                  ['site', 'database']))
        self.part_count = (
            Gauge('pg253_part_count',
                  'Part of the Multipart upload uploaded',
                  ['site', 'database']))
        self.first_backup = (
            Gauge('pg253_first_backup',
                  'Date of first backup',
                  ['site', 'database']))
        self.last_backup = (
            Gauge('pg253_last_backup',
                  'Date of last backup',
                  ['site', 'database']))
        self.backups = (
            Gauge('pg253_backups',
                  'All backups',
                  ['site', 'database', 'date', 'size', 'encrypted']))
        self.backup_duration = (
            Gauge('pg253_backup_duration',
                  'Duration of backup',
                  ['site', 'database']))
        self.error = (
            Gauge('pg253_error',
                  'Error during backup',
                  ['site', 'database']))
        self.site_error = (
            Gauge('pg253_site_error',
                  'Error at the site level (unreachable cluster, listing or pruning failure)',
                  ['site']))
        self.discovery_error = (
            Gauge('pg253_discovery_error',
                  'Error during the discovery of sites from Kubernetes Secrets '
                  '(API unreachable or invalid Secret)'))
        self._site_metrics = [
            self.current_bytes_read, self.current_bytes_write, self.part_count,
            self.first_backup, self.last_backup, self.backups, self.backup_duration,
            self.error, self.site_error]

    def shutdown(self):
        """ Gracefully stop the metrics server. """

        self.server.shutdown()
        self.server.server_close()
        self.server_thread.join()

    @staticmethod
    def _backup_labels(site, backup):
        return (site,
                backup.database,
                backup.dt.strftime(DATETIME_FORMAT),
                str(backup.size),
                str(backup.encrypted).lower())

    def set_backups(self, site, backups):
        """ Replace the known backups of a site and update the related metrics. """

        backups = list(backups)
        previous = self._backups.get(site, [])
        for backup in previous:
            self.backups.remove(*self._backup_labels(site, backup))
        for database in {backup.database for backup in previous}:
            self.first_backup.remove(site, database)
            self.last_backup.remove(site, database)

        self._backups[site] = backups

        dates_per_db = {}
        for backup in backups:
            self.backups.labels(*self._backup_labels(site, backup)).set(backup.dt.timestamp())
            dates_per_db.setdefault(backup.database, []).append(backup.dt)
        for database, dates in dates_per_db.items():
            self.first_backup.labels(site, database).set(min(dates).timestamp())
            self.last_backup.labels(site, database).set(max(dates).timestamp())

    def add_backup(self, site, backup):
        """ Register a new backup of a site. """

        self.set_backups(site, self._backups.get(site, []) + [backup])

    def set_backup_duration(self, site, database, duration):
        """ Set a "backup_duration" metric. """

        self.backup_duration.labels(site, database).set(duration)

    def set_error(self, site, database, value):
        """ Set the "error" metric of a database. """

        self.error.labels(site, database).set(value)

    def set_site_error(self, site, value):
        """ Set the "site_error" metric of a site. """

        self.site_error.labels(site).set(value)

    def set_discovery_error(self, value):
        """ Set the "discovery_error" metric. """

        self.discovery_error.set(value)

    def remove_site(self, site):
        """ Remove all the series of a site which is no longer backed up. """

        self._backups.pop(site, None)
        for metric in self._site_metrics:
            metric.remove_by_labels({'site': site})

    def reset_transfer(self, site, database):
        """ Reset the transfer related metrics. """

        self.current_bytes_read.labels(site, database).set(0)
        self.current_bytes_write.labels(site, database).set(0)

    def increment_read(self, site, database, count):
        """ Increment the bytes read related metrics. """

        self.current_bytes_read.labels(site, database).inc(count)
        self.total_bytes_read.inc(count)

    def increment_write(self, site, database, count):
        """ Increment the bytes write related metrics. """

        self.current_bytes_write.labels(site, database).inc(count)
        self.total_bytes_write.inc(count)

    def set_part(self, site, database, count):
        """ Set the part count metric. """

        self.part_count.labels(site, database).set(count)
