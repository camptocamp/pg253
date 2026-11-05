""" Module containing the functions to dump PostgreSQL databases. """

from subprocess import Popen, PIPE
from datetime import datetime
from threading import Thread
from dataclasses import dataclass
import logging
from gnupg import GPG

from pg253.utils import sizeof_fmt
from pg253.remote import S3Remote, Upload, Backup
from pg253.metrics import Metrics


class StdErr(Thread):
    """ Overrides the default Thread class. """
    def __init__(self, stream):
        Thread.__init__(self)
        self.stream = stream
        self.output = ""

    def run(self):
        while True:
            output = self.stream.read().decode()
            if len(output) == 0:
                break
            self.output += output


@dataclass
class Transfer: # pylint: disable=too-few-public-methods,too-many-instance-attributes
    """ Coordinates the PostgreSQL dump and sending of the dump to S3. """

    metrics: Metrics
    buffer_size: int
    s3_remote: S3Remote
    encryption_passphrase: str
    site: str
    pg_env: dict
    upload: Upload = None
    database: str = ''

    def upload_data(self, chunk):
        """ Uploads a chunk to the remote bucket. """

        if len(chunk) == 0:
            return False

        self.metrics.set_part(self.site, self.database, len(self.upload.parts))

        # Retrieve data from input in the buffer
        self.metrics.increment_read(self.site, self.database, len(chunk))

        # Push buffer to object storage
        self.upload.upload_part(chunk,
                          len(chunk),
                          self.buffer_size)

        self.metrics.increment_write(self.site, self.database, len(chunk))

        logging.info("[%s] Backup of database '%s': upload part %d, %s bytes written",
            self.site,
            self.database,
            len(self.upload.parts),
            sizeof_fmt(self.upload.bytes_uploaded))

        return False


    def backup_database(self, database, dump_cmd):
        """ Execute a PostgreSQL dump (dump_cmd is an argument list) and upload it
        in multiple parts to S3. """

        self.database = database
        backup_start = datetime.now()
        encrypted = self.encryption_passphrase != ''
        self.upload = self.s3_remote.start_upload(self.database, encrypted)
        self.metrics.reset_transfer(self.site, self.database)

        logging.info("[%s] Starting backup of database '%s' to %s/%s...",
            self.site,
            self.database,
            self.upload.target['Bucket'],
            self.upload.target['Key'])

        try:
            with Popen(dump_cmd, stdout=PIPE, stderr=PIPE, env=self.pg_env) as cmd_exec:
                s = StdErr(cmd_exec.stderr)
                s.start()

                if encrypted:
                    gpg = GPG()
                    gpg.buffer_size = self.buffer_size
                    gpg.on_data = self.upload_data
                    gpg.encrypt_file(
                        cmd_exec.stdout,
                        recipients=[],
                        passphrase=self.encryption_passphrase,
                        symmetric=True)
                else:
                    while data := cmd_exec.stdout.read(self.buffer_size):
                        self.upload_data(bytes(data))

                cmd_exec.wait()
                s.join()
                if self.upload.bytes_uploaded == 0 or cmd_exec.returncode != 0:
                    raise RuntimeError(
                        f"Error: no data transfered or error on pg_dump: {s.output}")

            self.upload.complete()
        except Exception:
            self.upload.abort()
            raise

        self.metrics.add_backup(self.site, Backup(
                database=self.database,
                dt=self.upload.start_time,
                size=self.upload.bytes_uploaded,
                path=self.upload.path,
                encrypted=encrypted))
        self.metrics.set_backup_duration(
                self.site,
                self.database,
                datetime.now().timestamp() - backup_start.timestamp())
        logging.info("[%s] Backup of database '%s' has been successfully uploaded.",
                     self.site,
                     self.database)
