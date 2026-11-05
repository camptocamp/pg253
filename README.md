![Build status](https://gitlab.com/camptocamp/is/tools/docker-postgres-backup-to-s3/badges/master/pipeline.svg "Build Status")

PG253 : Backup tools for DB As A Service like AWS RDS
=====================================================

This tools use `pg_dump` to backup one or several postgres clusters ("sites") and
send result to object storage. It focus on backuping big database with a little memory usage. It use a
fixed memory buffer that correspond to the multipart upload size. This tools
expose many through a prometheus endpoint.

# Configuration

PG253 is configured with a YAML file, `/etc/pg253/config.yml` by default. Another
path can be given with `--config` or the `PG253_CONFIG` environment variable.

```yaml
# Cron like scheduling definition. Default to "20 2 * * *"
schedule: "20 2 * * *"
# Prometheus endpoint port. Default to 9352
metrics_port: 9352
# Size of the main buffer, this parameter affect backup speed and memory usage.
# Default to 10485760 (10 MB)
buffer_size: 10485760

# Object storage, shared by all sites (mandatory)
s3:
  endpoint_url: http://minio:9000
  region: us-east-1
  bucket: pgbackups
  access_key_id: ACCESS_KEY
  secret_access_key: ${AWS_SECRET_ACCESS_KEY}
  prefix: backups/          # optional, default to ""

# Default settings for all sites (optional)
defaults:
  # Regexp to exclude databases. Default to ".*backup.*|postgres|rdsadmin|rdb|template.*"
  exclude_databases: ".*backup.*|postgres|rdsadmin|rdb|template.*"
  # Backups older than this value (in days) are deleted. Default to 15
  retention_days: 15
  # Backup all roles of the cluster, without password. Default to false
  backup_roles: false
  # Passphrase used to encrypt the backups with GPG. Empty: no encryption (default)
  encryption_passphrase: ""
  # Connection timeout to a cluster, in seconds. Default to 10
  connect_timeout: 10

# PostgreSQL clusters to backup (at least one)
sites:
  - name: production        # letters, digits, "-" and "_" only, must be unique
    host: db1.example.com
    port: 5432              # optional, default to 5432
    user: pgadmin
    password: ${PROD_PGPASSWORD}
    database: postgres      # optional, database used to list databases
    sslmode: require        # optional
  - name: staging
    host: db2.example.com
    user: pgadmin
    password: ${STAGING_PGPASSWORD}
    # any key of "defaults" can be overridden per site
    retention_days: 7
```

Any string value can reference an environment variable with `${VAR}`, which is
useful to keep secrets out of the file. An undefined variable is an error.

## Execution

At each scheduled run (or when the process receives `SIGUSR1`), sites are backed
up **sequentially**, one after the other, and databases of a site one after the
other:

* if a site is not reachable, it is skipped and the next site is processed
  (`pg253_site_error{site="..."}` is set to `1`),
* if the backup of a database fails, the next database is processed
  (`pg253_error{site="...",database="..."}` is set to `1`),
* a new run is skipped while a previous one is still in progress.

`SIGHUP` refreshes the backups metrics from the object storage.

## Storage layout

Each site has its own directory on the object storage:

```
<prefix><site>/postgres.<database>.<YYYYMMDD-HHMM>.dump[.gpg]
```

Retention is applied per site, only on the backups of the site directory.

## Monitoring

All metrics have a `site` label, and a `database` label when relevant:

* `pg253_first_backup`, `pg253_last_backup`: date of the first/last backup
* `pg253_backups`: all backups (with `date`, `size` and `encrypted` labels)
* `pg253_backup_duration`: duration of the last backup
* `pg253_error`: `1` if the last backup of the database failed
* `pg253_site_error`: `1` if the site was unreachable or the pruning failed
* `pg253_current_bytes_read`, `pg253_current_bytes_write`, `pg253_part_count`:
  progress of the current transfer
* `pg253_total_bytes_read`, `pg253_total_bytes_write`: totals, all sites included

# Encryption / Decryption

PG253 allows you to symmetrically encrypt your backups with GPG. To enable this
feature, set `encryption_passphrase` (globally in `defaults` or per site). If
omitted, backups will not be encrypted.

To restore an encrypted backup, you must first decrypt it with a standard GPG binary:

```bash
gpg --output mydatabase.dump --decrypt mydatabase-encrypted.dump
```

# Migration from 2.x

Version 3 is not backward compatible:

* environment variables (`PGHOST`, `AWS_S3_BUCKET`, `SCHEDULE`, ...) are replaced
  by the YAML configuration file,
* backups are stored in a directory per site: backups made by 2.x at the root of
  the prefix are ignored (neither listed nor pruned) and must be removed manually,
* metrics have a new `site` label: dashboards and alerts must be updated (the
  provided Grafana dashboard and Helm alerting rules are).
