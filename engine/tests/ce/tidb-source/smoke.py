# Copyright 2026 TenSafe, Inc.
"""Use one snapshot TSO and native changefeed to replicate a TiDB table to MySQL."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import signal
import subprocess
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen


def sha256(path):
    with open(path, "rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--cdc", type=Path, required=True)
    p.add_argument("--cdc-source", type=Path, required=True)
    p.add_argument("--mysql-client", default="mysql")
    p.add_argument(
        "--mysql-port", type=int, required=True, help="dedicated local MySQL sink"
    )
    p.add_argument("--password-file", type=Path, required=True)
    p.add_argument("--results", type=Path, required=True)
    args = p.parse_args()
    cdc = args.cdc.resolve(strict=True)
    compare = args.cdc_source.resolve(strict=True)
    pwdfile = args.password_file.resolve(strict=True)
    password = pwdfile.read_text().strip()
    root = args.results.resolve()
    root.mkdir(mode=0o700, parents=True, exist_ok=False)
    name = "ce" + secrets.token_hex(5)
    table = name + ".orders"
    dest = "127.0.0.1:" + str(args.mysql_port)
    api_base = "http://127.0.0.1:48300/api/v2/"

    def sql(port, stmt, secret=""):
        result = subprocess.run(
            [
                args.mysql_client,
                "--protocol=tcp",
                "-h127.0.0.1",
                "-P" + str(port),
                "-uroot",
                "-NB",
                "--connect-timeout=3",
            ],
            input=stmt,
            text=True,
            capture_output=True,
            env=dict(os.environ, MYSQL_PWD=secret),
            timeout=30,
        )
        if result.returncode:
            raise RuntimeError(result.stderr.strip())
        return result.stdout.strip()

    def source(stmt):
        return sql(44000, stmt)

    def target(stmt):
        return sql(args.mysql_port, stmt, password)

    def api(method, path, data=None):
        body = None if data is None else json.dumps(data).encode()
        req = Request(
            api_base + path,
            method=method,
            data=body,
            headers={"Content-Type": "application/json"},
        )
        try:
            with urlopen(req, timeout=15) as response:
                return json.loads(response.read() or b"{}")
        except HTTPError as exc:
            msg = (
                exc.read()
                .decode(errors="replace")
                .replace(quote(password, safe=""), "[redacted]")
                .replace(password, "[redacted]")
            )
            msg = re.sub(r"mysql://[^@ ]+@", "mysql://[redacted]@", msg)
            raise RuntimeError(
                f"CDC API {path}: HTTP {exc.code}: {msg[:1200]}"
            ) from None

    definition = f"CREATE DATABASE {name}; CREATE TABLE {table}(id INT PRIMARY KEY, note VARCHAR(32));"
    source(definition)
    target(definition)
    source(
        f"INSERT INTO {table} VALUES "
        + ",".join(f"({i},'baseline')" for i in range(1, 1025))
    )
    tso = int(
        source(
            f"BEGIN; SELECT COUNT(*) FROM {table}; SELECT @@tidb_current_ts; COMMIT;"
        ).splitlines()[-1]
    )
    if tso <= 0:
        raise RuntimeError("no source snapshot TSO")
    source(
        f"BEGIN; UPDATE {table} SET note='updated' WHERE id=1; DELETE FROM {table} WHERE id=2; "
        f"INSERT INTO {table} VALUES (2000,NULL); COMMIT;"
    )
    rows = source(
        f"SET @@tidb_snapshot='{tso}'; SELECT id,HEX(note) FROM {table} ORDER BY id;"
    ).splitlines()
    if rows != [f"{i}\t626173656C696E65" for i in range(1, 1025)]:
        raise RuntimeError("historical snapshot did not match the synthetic baseline")
    values = []
    for row in rows:
        key, note_hex = row.split("\t")
        value = (
            "NULL"
            if note_hex == "NULL"
            else "CONVERT(UNHEX('" + bytes.fromhex(note_hex).hex() + "') USING utf8mb4)"
        )
        values.append(f"({int(key)},{value})")
    target(f"INSERT INTO {table} VALUES " + ",".join(values))
    mapping = root / "tables.json"
    mapping.write_text(
        json.dumps(
            {
                "tables": [
                    {"source": table, "target_schema": name, "target_table": "orders"}
                ]
            }
        )
    )
    source_password = root / "source.pwd"
    source_password.touch(mode=0o600)  # dedicated TiDB fixture has no root password

    def diff(expected, label, repair=False):
        argv = [
            str(compare),
            "mysql",
            "sync-cmp",
            "--mysql-address",
            "127.0.0.1:44000",
            "--mysql-user",
            "root",
            "--mysql-password-file",
            str(source_password),
            "--tidb-address",
            dest,
            "--tidb-user",
            "root",
            "--tidb-password-file",
            str(pwdfile),
            "--mapping",
            str(mapping),
            "--output-dir",
            str(root / "compare"),
            "--recheck",
            "0",
        ]
        if repair:
            argv.append("--fix")
        with (root / (label + ".log")).open("wb") as stream:
            rc = subprocess.run(
                argv, cwd=root, stdout=stream, stderr=subprocess.STDOUT, timeout=90
            ).returncode
        if rc != expected:
            raise RuntimeError(f"{label}: sync-cmp returned {rc}, expected {expected}")

    def start():
        with (root / "console.log").open("ab") as stream:
            return subprocess.Popen(
                [
                    str(cdc),
                    "server",
                    "--newarch",
                    "--tz=UTC",
                    "--pd=http://127.0.0.1:42379",
                    "--addr=127.0.0.1:48300",
                    "--advertise-addr=127.0.0.1:48300",
                    "--cluster-id=" + name,
                    "--data-dir=" + str(root / "data"),
                    "--log-file=" + str(root / "cdc.log"),
                ],
                cwd=root,
                stdout=stream,
                stderr=subprocess.STDOUT,
            )

    def wait_for(test, desc, transient=False):
        deadline = time.monotonic() + 150
        while time.monotonic() < deadline:
            if worker.poll() is not None:
                raise RuntimeError(
                    "candidate server exited; inspect the private cdc.log and console.log"
                )
            try:
                if test():
                    return
            except (URLError, TimeoutError, RuntimeError):
                if not transient:
                    raise
            time.sleep(1)
        raise RuntimeError("timed out: " + desc)

    worker = start()
    feed = "changefeeds/" + name
    try:
        wait_for(
            lambda: api("GET", "status").get("is_owner")
            or api("GET", "changefeeds") is not None,
            "coordinator ready",
            True,
        )
        creation = {
            "changefeed_id": name,
            "start_ts": tso,
            "sink_uri": "mysql://root:"
            + quote(password, safe="")
            + "@"
            + dest
            + "/?time-zone=UTC",
            "replica_config": {"filter": {"rules": [table]}},
        }

        def create_when_ready():
            try:
                api("POST", "changefeeds", creation)
                return True
            except RuntimeError as exc:
                if "coordinator is not fully initialized" in str(exc):
                    return False
                raise

        wait_for(create_when_ready, "create changefeed after coordinator bootstrap")
        lookup = f"SELECT COUNT(*) FROM {table} WHERE (id=1 AND note='updated') OR (id=2000 AND note IS NULL)"
        wait_for(
            lambda: target(lookup) == "2"
            and target(f"SELECT COUNT(*) FROM {table} WHERE id=2") == "0",
            "post-snapshot DML",
        )

        def checkpoint():
            return int(api("GET", feed)["checkpoint_ts"])

        wait_for(lambda: checkpoint() > tso, "checkpoint advances past the snapshot")
        first_checkpoint = checkpoint()
        worker.kill()
        if worker.wait(timeout=20) != -signal.SIGKILL:
            raise RuntimeError("native capture did not exit via SIGKILL")
        source(f"INSERT INTO {table} VALUES (2001,'restart');")
        worker = start()
        wait_for(
            lambda: target(f"SELECT note FROM {table} WHERE id=2001") == "restart",
            "catch up from stored checkpoint",
        )
        wait_for(
            lambda: checkpoint() > first_checkpoint,
            "recovered checkpoint advances",
            True,
        )
        final_checkpoint = checkpoint()
        api("POST", feed + "/pause", {})
        wait_for(lambda: api("GET", feed).get("state") == "stopped", "feed paused")
        diff(0, "post-restart")
        target(
            f"DELETE FROM {table} WHERE id=1; UPDATE {table} SET note='wrong' WHERE id=2001;"
        )
        diff(1, "drift")
        diff(0, "repair", True)
        diff(0, "verified")
        if source(f"SELECT id,note FROM {table} ORDER BY id") != target(
            f"SELECT id,note FROM {table} ORDER BY id"
        ):
            raise RuntimeError("final rows differ")
        report = {
            "route": "tidb-mysql",
            "source_version": source("SELECT VERSION()"),
            "target_version": target("SELECT VERSION()"),
            "cdc_sha256": sha256(cdc),
            "cdc_source_sha256": sha256(compare),
            "snapshot_tso": tso,
            "checkpoint_before_kill": first_checkpoint,
            "checkpoint_after_recovery": final_checkpoint,
            "baseline_rows": len(rows),
            "final_rows": int(target(f"SELECT COUNT(*) FROM {table}")),
            "checks": [
                "TSO snapshot after concurrent committed DML",
                "same-TSO native changefeed",
                "candidate SIGKILL and recovery",
                "drift detection, basic repair and independent recheck",
            ],
        }
        api("DELETE", feed)
        (root / "result.json").write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps(report))
    finally:
        if worker.poll() is None:
            worker.send_signal(signal.SIGTERM)
            try:
                worker.wait(timeout=30)
            except subprocess.TimeoutExpired:
                worker.kill()
                worker.wait()


if __name__ == "__main__":
    main()
