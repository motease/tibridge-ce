# Copyright 2026 TenSafe, Inc.
"""Run a CE applier through a real target disconnect with verified source TLS."""

import argparse
import hashlib
import json
import os
import select
import socket
import socketserver
import subprocess
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

from commit_boundary import Lab, Scenario, lsn_offset, poll, process_exit


def describe_certificate(dir_path, *args):
    process = subprocess.run(
        ["openssl", *args],
        cwd=dir_path,
        capture_output=True,
        text=True,
        timeout=20,
    )
    if process.returncode:
        raise RuntimeError(
            f"could not configure a temporary TLS fixture: {process.stderr.strip()}"
        )
    return process.stdout


def install_pg_tls(lab, directory):
    """Install short-lived synthetic certificates in the isolated PG container."""
    directory.mkdir(mode=0o700)
    for name in ("ce-lab", "ce-other"):
        describe_certificate(
            directory,
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            f"/CN={name}-ca",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-keyout",
            f"{name}.key",
            "-out",
            f"{name}.crt",
        )
    describe_certificate(
        directory,
        "req",
        "-new",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-subj",
        "/CN=pg.ce-lab.invalid",
        "-keyout",
        "server.key",
        "-out",
        "server.csr",
    )
    (directory / "server.ext").write_text(
        "basicConstraints=critical,CA:FALSE\n"
        "keyUsage=critical,digitalSignature,keyEncipherment\n"
        "extendedKeyUsage=serverAuth\n"
        "subjectAltName=IP:127.0.0.1\n"
    )
    describe_certificate(
        directory,
        "x509",
        "-req",
        "-in",
        "server.csr",
        "-CA",
        "ce-lab.crt",
        "-CAkey",
        "ce-lab.key",
        "-CAcreateserial",
        "-days",
        "1",
        "-extfile",
        "server.ext",
        "-out",
        "server.crt",
    )
    for name in ("server.key", "server.crt"):
        lab.docker(
            "exec",
            "-T",
            "--user",
            "postgres",
            "pg",
            "sh",
            "-c",
            'umask 077; cat > "$PGDATA/$1"',
            "sh",
            name,
            sql=(directory / name).read_text(),
        )
    lab.pg("ALTER SYSTEM SET ssl = 'on';")
    lab.pg("SELECT pg_reload_conf();")
    poll(
        "fixture PostgreSQL TLS enabled",
        lambda: True if lab.pg("SHOW ssl;") == "on" else None,
    )
    return directory / "ce-lab.crt", directory / "ce-other.crt"


def close_socket(conn):
    try:
        conn.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    finally:
        conn.close()


class SwitchableTarget(socketserver.ThreadingTCPServer):
    """Close existing connections and refuse new ones while the target path is cut."""

    daemon_threads = True

    def __init__(self, upstream):
        self.upstream = upstream
        self.lock = threading.Lock()
        self.cut = False
        self.sessions = set()
        self.refused = 0
        super().__init__(("127.0.0.1", 0), RelayConnection)

    @property
    def address(self):
        return f"127.0.0.1:{self.server_address[1]}"

    def disconnect(self):
        with self.lock:
            self.cut = True
            sessions = tuple(self.sessions)
        for pair in sessions:
            for conn in pair:
                close_socket(conn)
        return len(sessions)

    def refusal_count(self):
        with self.lock:
            return self.refused

    def restore(self):
        with self.lock:
            self.cut = False


class RelayConnection(socketserver.BaseRequestHandler):
    def handle(self):
        with self.server.lock:
            if self.server.cut:
                self.server.refused += 1
                return
        try:
            with socket.create_connection(self.server.upstream, timeout=5) as upstream:
                upstream.settimeout(None)
                pair = (self.request, upstream)
                with self.server.lock:
                    if self.server.cut:
                        self.server.refused += 1
                        return
                    self.server.sessions.add(pair)
                try:
                    self.relay(pair)
                finally:
                    with self.server.lock:
                        self.server.sessions.discard(pair)
        except (OSError, ValueError):
            return

    @staticmethod
    def relay(pair):
        while True:
            ready, _, _ = select.select(pair, (), ())
            for incoming in ready:
                data = incoming.recv(65536)
                if not data:
                    return
                outgoing = pair[0] if incoming is pair[1] else pair[1]
                outgoing.sendall(data)


@contextmanager
def target_proxy(upstream):
    with SwitchableTarget(upstream) as proxy:
        worker = threading.Thread(target=proxy.serve_forever, daemon=True)
        worker.start()
        try:
            yield proxy
        finally:
            proxy.disconnect()
            proxy.shutdown()


def compare(task, name, ca, host=None, rejection=None):
    endpoint = task.endpoint.copy()
    if host:
        endpoint[endpoint.index("--pg-address") + 1] = host
    command = [
        task.lab.binary,
        "postgres",
        "sync-cmp",
        *endpoint,
        "--tidb-address",
        task.lab.mysql_addr,
        "--tidb-user",
        "root",
        "--tidb-password-file",
        str(task.lab.password_file),
        "--output-dir",
        str(task.root / ("compare-" + name)),
    ]
    result = subprocess.run(
        command,
        cwd=task.root,
        capture_output=True,
        text=True,
        timeout=75,
        env=dict(task.lab.env, PGSSLROOTCERT=str(ca)),
    )
    output = (result.stdout + result.stderr).replace(task.lab.password, "[redacted]")
    (task.root / f"{name}.log").write_text(output)
    if rejection:
        if result.returncode != 2 or rejection not in output.lower():
            raise RuntimeError(
                f"{name} did not reject the connection for the expected TLS reason"
            )
    elif result.returncode:
        raise RuntimeError(
            f"{name} independent compare failed, exit {result.returncode}"
        )
    return result.returncode


def checkpoint_for(task, rows, wal_range):
    state = task.state()
    checkpoint = state["checkpoint"]
    if state["rows"] != rows or not checkpoint or not checkpoint["source_commit_id"]:
        return None
    if (
        checkpoint["position_file"] == "lsn"
        and checkpoint["position_offset"] == checkpoint["commit_seq"]
        and wal_range[0]
        <= lsn_offset(checkpoint["source_commit_id"])
        < checkpoint["position_offset"]
        <= wal_range[1]
    ):
        return state
    return None


def run(lab, root):
    trusted, untrusted = install_pg_tls(lab, root / "tls")
    task = Scenario(lab, root / "fault", "network_disconnect")
    task.endpoint[task.endpoint.index("--pg-sslmode") + 1] = "verify-full"
    lab.env["PGSSLROOTCERT"] = str(trusted)
    wrong_host = "localhost:" + lab.pg_addr.rsplit(":", 1)[1]
    with ThreadPoolExecutor(max_workers=2) as pool:
        untrusted_check = pool.submit(
            compare,
            task,
            "untrusted-ca",
            untrusted,
            rejection="certificate signed by unknown authority",
        )
        hostname_check = pool.submit(
            compare,
            task,
            "wrong-hostname",
            trusted,
            host=wrong_host,
            rejection="wanted to match localhost",
        )
        negative_ca = untrusted_check.result()
        negative_name = hostname_check.result()

    def initial_state():
        exists = lab.mysql(
            "SELECT COUNT(*) FROM information_schema.tables "
            f"WHERE table_schema='{task.name}' AND table_name='external_source_checkpoint';"
        )
        if exists == "1":
            state = task.state()
            if (
                state["rows"] == [(1, "baseline"), (2, "baseline")]
                and state["checkpoint"]
            ):
                return state
        return None

    def replication_tls():
        return (
            lab.pg(
                "SELECT ssl.version,ssl.cipher FROM pg_stat_replication repl "
                "JOIN pg_stat_ssl ssl ON ssl.pid = repl.pid "
                f"WHERE repl.application_name='ticdc-{task.name}' AND ssl.ssl;"
            )
            or None
        )

    with target_proxy(lab.mysql_upstream) as proxy:
        worker = task.start(proxy.address)
        try:
            poll("initial copy with verified source TLS", initial_state, worker)
            version, cipher = poll(
                "active TLS replication session", replication_tls, worker
            ).split("|")
            warmup = task.source_transaction(
                f"UPDATE {task.name} SET note='warmup' WHERE id=1;"
            )
            baseline = poll(
                "applied warmup checkpoint",
                lambda: checkpoint_for(task, task.baseline, warmup),
                worker,
            )
            pid_before_cut = worker.pid
            closed = proxy.disconnect()
            if closed <= 0:
                raise RuntimeError(
                    "target cut did not close an existing applier connection"
                )
            change = task.source_transaction(
                f"UPDATE {task.name} SET note='{task.marker}' WHERE id=1;"
                f"DELETE FROM {task.name} WHERE id=2;"
                f"INSERT INTO {task.name} VALUES(3,'new');"
            )
            refused = poll(
                "new MySQL connections rejected during the cut",
                lambda: proxy.refusal_count() or None,
                worker,
            )
            during_outage = task.state()
            if during_outage != baseline:
                raise RuntimeError(
                    "checkpoint or target rows changed while all target writes were disconnected"
                )
            proxy.restore()
            recovered = poll(
                "same live applier catches up after target network restore",
                lambda: checkpoint_for(task, task.expected, change),
                worker,
            )
            pid_after_restore = worker.pid
            if worker.poll() is not None or pid_after_restore != pid_before_cut:
                raise RuntimeError(
                    "original applier process was absent during the recovery check"
                )
        finally:
            proxy.restore()
            process_exit(worker)
    compared = compare(task, "verified", trusted)
    with Path(lab.binary).open("rb") as candidate:
        digest = hashlib.file_digest(candidate, "sha256").hexdigest()
    return {
        "route": "postgres-mysql",
        "source_version": lab.pg("SHOW server_version;"),
        "target_version": lab.mysql("SELECT VERSION();"),
        "cdc_source_sha256": digest,
        "source_tls": {
            "verification_mode": "verify-full",
            "root_source": "PGSSLROOTCERT",
            "replication_protocol": version,
            "replication_cipher": cipher,
            "rejection_command": "postgres sync-cmp",
            "expected_ip_san": "127.0.0.1",
            "untrusted_ca": {"root": "independent fixture CA", "exit": negative_ca},
            "wrong_hostname": {"name": "localhost", "exit": negative_name},
        },
        "target_disconnect": {
            "existing_connections_closed": closed,
            "new_connections_refused_before_restore": refused,
            "baseline": baseline,
            "during_outage": during_outage,
            "source_change_wal_range": change,
            "recovered": recovered,
            "pid_before_cut": pid_before_cut,
            "pid_after_restore": pid_after_restore,
            "same_applier_process": pid_before_cut == pid_after_restore,
            "independent_compare_exit": compared,
        },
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
    os.umask(0o077)
    report = run(Lab(args, password), root)
    text = json.dumps(report, indent=2) + "\n"
    (root / "result.json").write_text(text)
    print(text, end="")


if __name__ == "__main__":
    main()
