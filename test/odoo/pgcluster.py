"""Throwaway PostgreSQL 16 clusters for the Odoo harness.

A cluster lives in one directory, listens only on a Unix socket in that
directory, and writes a CSV log of every statement so capture.py can turn
it into a corpus. Nothing here touches a system cluster.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import time
from pathlib import Path

DEFAULT_PG_BIN = "/usr/lib/postgresql/16/bin"

# Settings that make the CSV log a complete record of what a client sent.
CAPTURE_CONF = """
logging_collector = on
log_destination = 'csvlog'
log_directory = 'log'
log_filename = 'postgresql.log'
log_rotation_size = 0
log_rotation_age = 0
log_statement = 'all'
log_min_error_statement = 'error'
log_min_messages = 'warning'
log_error_verbosity = 'default'
"""

BASE_CONF = """
listen_addresses = ''
max_connections = 200
shared_buffers = '256MB'
fsync = {fsync}
synchronous_commit = {fsync}
full_page_writes = {fsync}
max_locks_per_transaction = 256
"""


class Cluster:
    def __init__(self, root: Path, pg_bin: str | None = None, port: int = 5499):
        self.root = Path(root).resolve()
        self.data = self.root / "data"
        self.sock = self.root / "sock"
        self.pg_bin = Path(pg_bin or os.environ.get("PG_BIN", DEFAULT_PG_BIN))
        self.port = port
        # initdb and postgres refuse to run as root. Under root (a CI
        # container, say) run them as PG_RUN_AS, default "postgres".
        self.run_as = os.environ.get("PG_RUN_AS") or ("postgres" if os.geteuid() == 0 else None)
        self.role = self.run_as or os.environ.get("USER") or "postgres"
        # Odoo refuses to connect as "postgres", and in production it runs as
        # an ordinary role that may create databases. Clients use this one.
        self.app_role = os.environ.get("ODOO_DB_USER", "odoo")

    # -- helpers -----------------------------------------------------------
    def bin(self, name: str) -> str:
        return str(self.pg_bin / name)

    def server_cmd(self, argv: list[str]) -> list[str]:
        return (["runuser", "-u", self.run_as, "--"] + argv) if self.run_as else argv

    def env(self) -> dict[str, str]:
        env = dict(os.environ)
        env["PGHOST"] = str(self.sock)
        env["PGPORT"] = str(self.port)
        env["PGUSER"] = self.role
        env.pop("PGDATABASE", None)
        return env

    def dsn(self, dbname: str) -> str:
        return f"host={self.sock} port={self.port} user={self.app_role} dbname={dbname}"

    @property
    def csvlog(self) -> Path:
        return self.data / "log" / "postgresql.csv"

    # -- lifecycle ---------------------------------------------------------
    def init(self, capture: bool = False, fsync: bool = True, extra_conf: str = "") -> None:
        if self.root.exists():
            shutil.rmtree(self.root)
        self.sock.mkdir(parents=True)
        if self.run_as:
            shutil.chown(self.root, self.run_as)
            shutil.chown(self.sock, self.run_as)
        subprocess.run(
            self.server_cmd([self.bin("initdb"), "-D", str(self.data), "-U", self.role,
                             "--encoding=UTF8", "--locale=C.UTF-8", "--auth=trust"]),
            check=True, stdout=subprocess.DEVNULL,
        )
        conf = BASE_CONF.format(fsync="on" if fsync else "off")
        conf += f"unix_socket_directories = '{self.sock}'\nport = {self.port}\n"
        if capture:
            conf += CAPTURE_CONF
        conf += extra_conf
        with open(self.data / "postgresql.conf", "a") as f:
            f.write("\n# test/odoo harness\n" + conf)

    def running(self) -> bool:
        return subprocess.run(self.server_cmd([self.bin("pg_ctl"), "-D", str(self.data), "status"]),
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0

    def start(self) -> None:
        if self.running():
            return
        subprocess.run(
            self.server_cmd([self.bin("pg_ctl"), "-D", str(self.data), "-l", str(self.root / "server.log"),
                             "-w", "-t", "60", "start"]),
            check=True, stdout=subprocess.DEVNULL,
        )
        self.psql("postgres", f"""
            DO $$ BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{self.app_role}') THEN
                    CREATE ROLE "{self.app_role}" LOGIN CREATEDB;
                END IF;
            END $$""")

    def stop(self, mode: str = "fast") -> None:
        if (self.data / "postmaster.pid").exists():
            subprocess.run(
                self.server_cmd([self.bin("pg_ctl"), "-D", str(self.data), "-m", mode, "-w", "stop"]),
                check=False, stdout=subprocess.DEVNULL,
            )

    def psql(self, db: str, sql: str) -> str:
        out = subprocess.run(
            [self.bin("psql"), "-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-d", db, "-c", sql],
            check=True, capture_output=True, text=True, env=self.env(),
        )
        return out.stdout.strip()

    def create_odoo_db(self, name: str, template: str = "template0") -> None:
        """Create a database the way Odoo 20's _create_empty_database does."""
        collate = "LC_COLLATE 'C'" if template == "template0" else ""
        self.psql("postgres", f'CREATE DATABASE "{name}" OWNER "{self.app_role}" ENCODING \'unicode\' {collate} TEMPLATE "{template}"')

    def drop_db(self, name: str) -> None:
        self.psql("postgres", f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')

    def wait_log_flushed(self, seconds: float = 1.0) -> None:
        # The logging collector writes asynchronously; give it a moment
        # after the last client disconnects.
        time.sleep(seconds)
