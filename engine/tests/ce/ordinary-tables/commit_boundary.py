# Copyright 2026 TenSafe, Inc.
"""Kill the ordinary PostgreSQL applier at MySQL's actual COMMIT packet boundary."""

import argparse
import hashlib
import json
import os
import re
import secrets
import signal
import socket
import socketserver
import subprocess
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import quote


def read_exactly(conn, size):
    data = bytearray()
    while len(data) < size:
        part = conn.recv(size - len(data))
        if not part:
            raise EOFError
        data.extend(part)
    return data


class CommitGate(socketserver.ThreadingTCPServer):
    """Relay a designated synthetic transaction over unencrypted loopback MySQL."""

    daemon_threads = True

    def __init__(self, upstream, marker, boundary):
        self.upstream = upstream
        self.marker = marker.encode()
        self.boundary = boundary
        self.hit = threading.Event()
        self.done = threading.Event()
        self.observed = None
        self.failure = None
        super().__init__(("127.0.0.1", 0), GateConnection)


class GateConnection(socketserver.BaseRequestHandler):
    def handle(self):
        try:
            with socket.create_connection(self.server.upstream, timeout=10) as upstream:
                upstream.settimeout(None)
                self.relay(upstream)
        except (EOFError, OSError):
            pass  # Independent health-check connections may close during startup.

    def relay(self, upstream):
        seen_marker = False
        expect_commit_reply = threading.Event()

        def upstream_frames():
            nonlocal seen_marker
            try:
                while not self.server.done.is_set():
                    header = read_exactly(self.request, 4)
                    payload = read_exactly(
                        self.request, int.from_bytes(header[:3], "little")
                    )
                    if header[3] == 0 and payload and payload[0] == 0x03:
                        command = payload[1:].strip()
                        if self.server.marker in command:
                            seen_marker = True
                        if seen_marker and command.upper().rstrip(b";") == b"COMMIT":
                            if self.server.boundary == "before_commit":
                                self.block(
                                    "client COM_QUERY COMMIT withheld before upstream send"
                                )
                                return
                            expect_commit_reply.set()
                    upstream.sendall(header + payload)
            except (EOFError, OSError):
                pass
            finally:
                try:
                    upstream.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

        worker = threading.Thread(target=upstream_frames, daemon=True)
        worker.start()
        while not self.server.done.is_set():
            header = read_exactly(upstream, 4)
            payload = read_exactly(upstream, int.from_bytes(header[:3], "little"))
            if expect_commit_reply.is_set():
                if header[3] != 1 or not payload or payload[0] != 0x00:
                    self.server.failure = (
                        "MySQL reply to synthetic COMMIT was not an OK packet"
                    )
                    self.server.hit.set()
                    return
                self.block("server COMMIT OK withheld before client receive")
                return
            self.request.sendall(header + payload)

    def block(self, observation):
        self.server.observed = observation
        self.server.hit.set()
        self.server.done.wait()


@contextmanager
def commit_gate(upstream, marker, boundary):
    with CommitGate(upstream, marker, boundary) as gate:
        worker = threading.Thread(target=gate.serve_forever, daemon=True)
        worker.start()
        try:
            yield gate
        finally:
            gate.done.set()
            gate.shutdown()


def poll(description, attempt, worker=None, timeout=75):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if worker is not None and worker.poll() is not None:
            raise RuntimeError(
                f"applier exited {worker.returncode} before {description}"
            )
        result = attempt()
        if result is not None:
            return result
        time.sleep(0.25)
    raise RuntimeError(f"timed out waiting for {description}")


def process_exit(worker, kill=False):
    if worker.poll() is None:
        worker.send_signal(signal.SIGKILL if kill else signal.SIGINT)
    try:
        result = worker.wait(timeout=30)
    except subprocess.TimeoutExpired:
        worker.kill()
        worker.wait()
        raise
    if kill and result != -signal.SIGKILL:
        raise RuntimeError(f"expected SIGKILL, got {result}")


class Lab:
    def __init__(self, args, password):
        self.compose = [
            "docker",
            "compose",
            "-p",
            args.project,
            "-f",
            str(args.compose.resolve()),
        ]
        self.env = dict(os.environ, CE_LAB_PASSWORD=password)
        self.password = password
        self.password_file = args.password_file.resolve()
        self.binary = str(args.binary.resolve(strict=True))
        self.pg_addr = self.port("pg", "5432")
        self.mysql_addr = self.port("mysql", "3306")
        host, port = self.mysql_addr.split(":")
        self.mysql_upstream = (host, int(port))

    def docker(self, *args, sql=None):
        result = subprocess.run(
            self.compose + list(args),
            input=sql,
            env=self.env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        if result.returncode:
            raise RuntimeError(
                result.stderr.replace(self.password, "[redacted]").strip()
            )
        return result.stdout.rstrip("\r\n")

    def port(self, service, port):
        address = self.docker("port", service, port)
        if not re.fullmatch(r"127[.]0[.]0[.]1:[1-9][0-9]{0,4}", address):
            raise RuntimeError("expected a single loopback-only published lab port")
        return address

    def pg(self, sql):
        return self.docker(
            "exec",
            "-T",
            "pg",
            "psql",
            "-X",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            "postgres",
            "-d",
            "ce",
            "-Atq",
            sql=sql,
        )

    def mysql(self, sql):
        return self.docker(
            "exec",
            "-T",
            "mysql",
            "sh",
            "-c",
            'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -NB',
            sql=sql,
        )


def lsn_offset(lsn):
    high, low = lsn.split("/")
    return (int(high, 16) << 32) | int(low, 16)


class Scenario:
    def __init__(self, lab, root, boundary):
        self.lab = lab
        self.root = root
        root.mkdir(mode=0o700)
        self.boundary = boundary
        self.name = "ce_" + secrets.token_hex(4)
        self.marker = "commit_" + secrets.token_hex(6)
        self.baseline = [(1, "warmup"), (2, "baseline")]
        self.expected = [(1, self.marker), (3, "new")]
        self.lab.pg(
            f"CREATE TABLE {self.name}(id INT PRIMARY KEY, note varchar(32));"
            f"ALTER TABLE {self.name} REPLICA IDENTITY FULL;"
            f"INSERT INTO {self.name} VALUES(1,'baseline'),(2,'baseline');"
        )
        self.lab.mysql(
            f"CREATE DATABASE {self.name};"
            f"CREATE TABLE {self.name}.orders(id INT PRIMARY KEY, note VARCHAR(32)) ENGINE=InnoDB;"
        )
        mapping = root / "tables.json"
        mapping.write_text(
            json.dumps(
                {
                    "tables": [
                        {
                            "source": f"ce.public.{self.name}",
                            "target_schema": self.name,
                            "target_table": "orders",
                        }
                    ]
                }
            )
        )
        self.endpoint = [
            "--pg-address",
            lab.pg_addr,
            "--pg-database",
            "ce",
            "--pg-user",
            "postgres",
            "--pg-password-file",
            str(lab.password_file),
            "--pg-sslmode",
            "disable",
            "--mapping",
            str(mapping),
        ]

    def start(self, address):
        cmd = [
            self.lab.binary,
            "postgres",
            "sync",
            *self.endpoint,
            "--pg-consistent-snapshot",
            "--applier-name",
            self.name,
            "--source-id",
            f"postgres:{self.name}",
            "--checkpoint-schema",
            self.name,
            "--checkpoint-interval",
            "200ms",
        ]
        url = (
            f"mysql://root:{quote(self.lab.password, safe='')}@{address}"
            "/?time-zone=UTC&multi-stmt-enable=false&cache-prep-stmts=false"
        )
        with (self.root / "capture.log").open("ab") as log:
            return subprocess.Popen(
                cmd,
                cwd=self.root,
                stdout=log,
                stderr=subprocess.STDOUT,
                env=dict(self.lab.env, POSTGRES_APPLIER_SINK_URI=url),
            )

    def state(self):
        table = f"{self.name}.external_source_checkpoint"
        raw = self.lab.mysql(
            "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ;"
            "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY;"
            f"SELECT id,note FROM {self.name}.orders ORDER BY id;"
            f"SELECT 'checkpoint',position_file,position_offset,commit_seq,source_commit_id "
            f"FROM {table} WHERE applier_name='{self.name}';"
            "COMMIT;"
        )
        rows = []
        checkpoint = None
        for line in raw.splitlines():
            columns = line.split("\t")
            if columns[0] == "checkpoint":
                checkpoint = {
                    "position_file": columns[1],
                    "position_offset": int(columns[2]),
                    "commit_seq": int(columns[3]),
                    "source_commit_id": columns[4],
                }
            else:
                rows.append((int(columns[0]), columns[1]))
        return {"rows": rows, "checkpoint": checkpoint}

    def check_equal(self):
        cmd = [
            self.lab.binary,
            "postgres",
            "sync-cmp",
            *self.endpoint,
            "--tidb-address",
            self.lab.mysql_addr,
            "--tidb-user",
            "root",
            "--tidb-password-file",
            str(self.lab.password_file),
            "--output-dir",
            str(self.root / "compare"),
        ]
        with (self.root / "verified.log").open("wb") as log:
            result = subprocess.run(
                cmd,
                cwd=self.root,
                stdout=log,
                stderr=subprocess.STDOUT,
                timeout=90,
            )
        if result.returncode:
            raise RuntimeError("independent sync-cmp compare failed")

    def source_transaction(self, sql):
        wal_offsets = self.lab.pg(
            "SELECT pg_current_wal_insert_lsn();"
            "BEGIN;" + sql + "COMMIT;"
            "SELECT pg_current_wal_insert_lsn();"
        ).splitlines()
        return tuple(lsn_offset(lsn) for lsn in wal_offsets)

    def run(self):
        with commit_gate(self.lab.mysql_upstream, self.marker, self.boundary) as gate:
            worker = self.start(f"127.0.0.1:{gate.server_address[1]}")
            try:

                def copied():
                    ready = self.lab.mysql(
                        "SELECT COUNT(*) FROM information_schema.tables "
                        f"WHERE table_schema='{self.name}' "
                        "AND table_name='external_source_checkpoint';"
                    )
                    if ready != "1":
                        return None
                    state = self.state()
                    if (
                        state["rows"] == [(1, "baseline"), (2, "baseline")]
                        and state["checkpoint"]
                    ):
                        return state
                    return None

                poll("full copy checkpoint", copied, worker)
                warmup_range = self.source_transaction(
                    f"UPDATE {self.name} SET note='warmup' WHERE id=1;"
                )

                def checkpoint_for(rows, wal_range):
                    state = self.state()
                    checkpoint = state["checkpoint"]
                    if (
                        state["rows"] != rows
                        or not checkpoint
                        or not checkpoint["source_commit_id"]
                    ):
                        return None
                    commit_lsn = lsn_offset(checkpoint["source_commit_id"])
                    if (
                        checkpoint["position_file"] == "lsn"
                        and checkpoint["position_offset"] == checkpoint["commit_seq"]
                        and wal_range[0]
                        <= commit_lsn
                        < checkpoint["position_offset"]
                        <= wal_range[1]
                    ):
                        return state
                    return None

                warmed = poll(
                    "warmup DML checkpoint",
                    lambda: checkpoint_for(self.baseline, warmup_range),
                    worker,
                )
                fault_range = self.source_transaction(
                    f"UPDATE {self.name} SET note='{self.marker}' WHERE id=1;"
                    f"DELETE FROM {self.name} WHERE id=2;"
                    f"INSERT INTO {self.name} VALUES(3,'new');"
                )
                poll("packet gate", lambda: True if gate.hit.is_set() else None, worker)
                if gate.failure or not gate.observed:
                    raise RuntimeError(
                        gate.failure or "missing exact COMMIT observation"
                    )
                held = self.state()
                wanted = (
                    self.baseline if self.boundary == "before_commit" else self.expected
                )
                if held["rows"] != wanted or held["checkpoint"] != warmed["checkpoint"]:
                    raise RuntimeError(
                        f"target state inconsistent at the gated COMMIT; warmup={warmed}, actual={held}"
                    )
                process_exit(worker, kill=True)
                observation = gate.observed
            finally:
                if worker.poll() is None:
                    process_exit(worker, kill=gate.hit.is_set())

        crashed = self.state()
        if held != crashed:
            raise RuntimeError("target contents/checkpoint changed after SIGKILL")
        worker = self.start(self.lab.mysql_addr)
        try:
            resumed = poll(
                "recovery DML checkpoint",
                lambda: checkpoint_for(self.expected, fault_range),
                worker,
            )
        finally:
            process_exit(worker)
        self.check_equal()
        return {
            "packet_gate": observation,
            "applier_exit_signal": "SIGKILL",
            "baseline": warmed,
            "warmup_wal_range": warmup_range,
            "fault_wal_range": fault_range,
            "held": held,
            "after_kill": crashed,
            "after_recovery": resumed,
            "independent_compare_exit": 0,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument(
        "--compose", type=Path, default=Path(__file__).with_name("compose.yaml")
    )
    parser.add_argument("--project", required=True)
    parser.add_argument("--password-file", required=True, type=Path)
    parser.add_argument("--results", required=True, type=Path)
    args = parser.parse_args()
    password = args.password_file.read_text().strip()
    if not password:
        parser.error("empty lab password")
    root = args.results.resolve()
    root.mkdir(mode=0o700)
    lab = Lab(args, password)
    with Path(lab.binary).open("rb") as file:
        digest = hashlib.file_digest(file, "sha256").hexdigest()
    report = {
        "route": "postgres-mysql",
        "source_version": lab.pg("SHOW server_version;"),
        "target_version": lab.mysql("SELECT VERSION();"),
        "cdc_source_sha256": digest,
        "target_dml_transport": "standalone COMMIT, multi-stmt-enable=false, cache-prep-stmts=false",
        "scenarios": {},
    }
    for case in ("before_commit", "after_commit_before_client_ack"):
        report["scenarios"][case] = Scenario(lab, root / case, case).run()
    (root / "result.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
