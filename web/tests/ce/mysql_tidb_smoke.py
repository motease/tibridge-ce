# Copyright 2026 TenSafe, Inc.

"""Exercise the Web CE API against an isolated local MySQL → TiDB fixture."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--web", type=Path, required=True)
parser.add_argument("--engine-dir", type=Path, required=True)
parser.add_argument("--mysql-client", default="mysql")
parser.add_argument("--mysql-port", type=int, required=True)
parser.add_argument("--tidb-port", type=int, required=True)
parser.add_argument("--password-file", type=Path, required=True)
parser.add_argument("--admin-password-file", type=Path, required=True)
parser.add_argument("--results", type=Path, required=True)
args = parser.parse_args()
engine = args.engine_dir.resolve(strict=True)
web = args.web.resolve(strict=True)
run = args.results.resolve()
run.mkdir(mode=0o700)
password = args.password_file.read_text().strip()
admin_password = args.admin_password_file.read_text().strip()
if not password or not admin_password:
    parser.error("both local fixture password files must be nonempty")
name = "ce" + secrets.token_hex(5)
table = name + ".orders"
catalog = f"/api/ticdc/tasks/{name}"
with socket.socket() as probe:
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]


def sql(port, statement, password=""):
    result = subprocess.run(
        [
            args.mysql_client,
            "--protocol=tcp",
            "-h127.0.0.1",
            "-P" + str(port),
            "-uroot",
            "-NB",
        ],
        text=True,
        input=statement,
        capture_output=True,
        env=dict(os.environ, MYSQL_PWD=password),
        timeout=20,
    )
    if result.returncode:
        raise RuntimeError(
            result.stderr.replace(password, "[redacted]") if password else result.stderr
        )
    return result.stdout.strip()


def source(statement):
    return sql(args.mysql_port, statement, password)


def target(statement):
    return sql(args.tidb_port, statement)


base = f"CREATE DATABASE {name}; CREATE TABLE {table}(id INT PRIMARY KEY,note VARCHAR(32));"
source(base)
target(base)
source(
    f"INSERT INTO {table} VALUES " + ",".join(f"({i},'initial')" for i in range(1, 33))
)
token = ""


def api(method, route, data=None):
    hdr = (
        {"Content-Type": "application/json", "Authorization": "Bearer " + token}
        if token
        else {"Content-Type": "application/json"}
    )
    try:
        with urlopen(
            Request(
                f"http://127.0.0.1:{port}" + route,
                None if data is None else json.dumps(data).encode(),
                hdr,
                method=method,
            ),
            timeout=30,
        ) as res:
            raw = res.read()
            if password.encode() in raw:
                raise RuntimeError("Web returned a test database credential")
            return json.loads(raw) if raw else {}
    except HTTPError as exc:
        raise RuntimeError(
            f"{method} {route} HTTP {exc.code}: "
            + exc.read()
            .decode(errors="replace")
            .replace(password, "[redacted]")
            .replace(admin_password, "[redacted]")[:1500]
        ) from None


def until(condition, name, seconds=80):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if condition():
            return
        if worker.poll() is not None:
            raise RuntimeError("Web worker exited")
        time.sleep(0.4)
    status = api("GET", catalog) if token else {}
    raise RuntimeError(
        name
        + " failed; state="
        + str(status.get("state"))
        + " compare="
        + str(status.get("compare"))
        + " error="
        + str(status.get("error", "")).replace(password, "[redacted]")
    )


def ready():
    try:
        api("GET", "/api/ready")
        return True
    except URLError:
        return False


with (run / "server.log").open("wb") as log:
    worker = subprocess.Popen(
        [
            str(web),
            "-addr",
            f"127.0.0.1:{port}",
            "-disable-captcha",
            "-ui-dir",
            str(run / "no-ui"),
        ],
        env=dict(
            os.environ,
            DBNGINX_WEB_TICDC_BINARY=str(engine / "cdc"),
            DBNGINX_WEB_TICDC_DATA_DIR=str(run / "data"),
        ),
        stdout=log,
        stderr=subprocess.STDOUT,
    )
try:
    until(ready, "web startup")
    token = api(
        "POST", "/api/auth/login", {"username": "admin", "password": admin_password}
    )["token"]
    api(
        "POST",
        "/api/ticdc/tasks",
        {
            "id": name,
            "name": "CE lab table",
            "engine": "mysql",
            "source": {
                "address": f"127.0.0.1:{args.mysql_port}",
                "user": "root",
                "password": password,
            },
            "target": {
                "address": f"127.0.0.1:{args.tidb_port}",
                "user": "root",
                "password": "",
            },
            "objects": [
                {
                    "source": table,
                    "kind": "table",
                    "target_schema": name,
                    "target_table": "orders",
                }
            ],
        },
    )
    api("POST", catalog + "/start")
    until(lambda: target(f"SELECT COUNT(*) FROM {table}") == "32", "initialization")
    source(
        f"UPDATE {table} SET note='changed' WHERE id=1; DELETE FROM {table} WHERE id=2; INSERT INTO {table} VALUES (99,NULL);"
    )
    until(
        lambda: target(f"SELECT id,note FROM {table} WHERE id IN (1,2,99) ORDER BY id")
        == "1\tchanged\n99\tNULL",
        "row changes",
    )
    api("POST", catalog + "/pause")
    until(lambda: api("GET", catalog)["state"] == "paused", "pause")
    source(f"INSERT INTO {table} VALUES (100,'resume');")
    api("POST", catalog + "/resume")
    until(
        lambda: target(f"SELECT note FROM {table} WHERE id=100") == "resume", "resume"
    )
    api("POST", catalog + "/pause")
    until(lambda: api("GET", catalog)["state"] == "paused", "second pause")
    target(
        f"DELETE FROM {table} WHERE id=1; UPDATE {table} SET note='wrong' WHERE id=100;"
    )
    api("POST", catalog + "/compare")
    until(lambda: api("GET", catalog).get("compare") == "different", "detected drift")
    api("POST", catalog + "/repair")
    until(lambda: api("GET", catalog).get("compare") == "repaired", "repair")
    api("POST", catalog + "/compare")
    until(lambda: api("GET", catalog).get("compare") == "equal", "verified")
    check = f"SELECT id,note FROM {table} ORDER BY id"
    if source(check) != target(check):
        raise RuntimeError("SQL row check failed")

    def digest(path):
        with path.open("rb") as fp:
            return hashlib.file_digest(fp, "sha256").hexdigest()

    report = {
        "route": "web-mysql-tidb",
        "source_version": source("SELECT VERSION()"),
        "target_version": target("SELECT VERSION()"),
        "web_sha256": digest(web),
        "engine_sha256": digest(engine / "cdc"),
        "table_engine_sha256": digest(engine / "cdc-source"),
        "checks": [
            "local login",
            "create task without license",
            "start and full copy",
            "incremental insert/update/delete",
            "pause and resume",
            "detect drift",
            "verified repair and independent SQL row check",
        ],
        "final_rows": int(target(f"SELECT COUNT(*) FROM {table}")),
    }
    (run / "result.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report))
finally:
    if worker.poll() is None:
        worker.send_signal(signal.SIGTERM)
        try:
            worker.wait(timeout=25)
        except subprocess.TimeoutExpired:
            worker.kill()
            worker.wait()
