# Copyright 2026 TenSafe, Inc.
"""Exercise an ordinary-table route in the isolated TiBridge Docker Compose lab."""
import argparse
import hashlib
import json
import os
import re
from pathlib import Path
import secrets
import signal
import subprocess
import time
from urllib.parse import quote

from oracle_lab import OpenOracleTransaction, oracle_sql, prepare_oracle


def binary_hash(path):
    digest = hashlib.sha256()
    with open(path, "rb") as src:
        for chunk in iter(lambda: src.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--password-file", required=True, type=Path)
    parser.add_argument("--project", required=True, help="Docker Compose lab project")
    parser.add_argument(
        "--results", required=True, type=Path, help="a new private directory"
    )
    parser.add_argument(
        "--source", choices=["postgres", "mysql", "oracle", "mssql"], default="postgres"
    )
    parser.add_argument("--target", choices=["mysql", "tidb"], default="mysql")
    parser.add_argument(
        "--open-transaction",
        action="store_true",
        help="hold an Oracle insert across the fixed snapshot SCN",
    )
    parser.add_argument(
        "--crash-restart",
        action="store_true",
        help="use SIGKILL for the first stop after observing target DML",
    )
    parser.add_argument(
        "--lose-pg-wal",
        action="store_true",
        help="invalidate an inactive PostgreSQL slot by recycling its WAL in a fresh lab",
    )
    parser.add_argument(
        "--docker-linux-arm64-image",
        help="run the Linux arm64 candidate in this local image on the fixture network",
    )
    args = parser.parse_args()
    if args.lose_pg_wal and args.source != "postgres":
        parser.error("--lose-pg-wal requires a PostgreSQL source")
    if args.open_transaction and args.source != "oracle":
        parser.error("--open-transaction requires an Oracle source")
    if args.source == args.target:
        parser.error("source and target must use separate lab services")
    binary = str(args.binary.resolve(strict=True))
    password_file = str(args.password_file.resolve(strict=True))
    password = Path(password_file).read_text().strip()
    if not password:
        parser.error("empty lab password")
    root = args.results.resolve()
    root.mkdir(mode=0o700, parents=True, exist_ok=False)
    compose = [
        "docker",
        "compose",
        "-p",
        args.project,
        "-f",
        str(Path(__file__).with_name("compose.yaml").resolve()),
    ]
    env = dict(os.environ, CE_LAB_PASSWORD=password)

    def docker(*command, sql=None):
        result = subprocess.run(
            compose + list(command),
            input=sql,
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        if result.returncode:
            diagnostic = (
                (result.stderr or result.stdout).strip().replace(password, "[redacted]")
            )
            if sql and "identified by" in sql.lower():
                diagnostic = "Oracle lab user creation failed: " + " ".join(
                    line for line in diagnostic.splitlines() if line.startswith("ORA-")
                )
            raise RuntimeError(diagnostic)
        return result.stdout.strip()

    def pg(sql):
        return docker(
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

    def mysql(sql):
        return docker(
            "exec",
            "-T",
            "mysql",
            "sh",
            "-c",
            'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -NB',
            sql=sql,
        )

    def target(sql):
        if args.target == "mysql":
            return mysql(sql)
        return docker(
            "exec",
            "-T",
            "mysql",
            "mysql",
            "-h",
            "tidb",
            "-P",
            "4000",
            "-uroot",
            "-NB",
            sql=sql,
        )

    source_service, source_port = {
        "postgres": ("pg", "5432"),
        "mysql": ("mysql", "3306"),
        "oracle": ("oracle", "1521"),
        "mssql": ("mssql", "1433"),
    }[args.source]
    source_addr = docker("port", source_service, source_port)
    target_addr = docker(
        "port", args.target, "4000" if args.target == "tidb" else "3306"
    )
    if args.docker_linux_arm64_image:
        source_addr = f"{source_service}:{source_port}"
        target_addr = f"{args.target}:{'4000' if args.target == 'tidb' else '3306'}"
    target_password = password if args.target == "mysql" else ""
    target_password_file = root / "target.pwd"
    target_password_file.touch(mode=0o600)
    target_password_file.write_text(target_password)
    table = "ce_" + secrets.token_hex(4)
    schema = table
    if args.source == "postgres":
        source_sql = pg
        version_sql = "SHOW server_version;"
        source_table = table
        mapped_name = "ce.public." + table
        pg(
            f"CREATE TABLE {table}(id integer PRIMARY KEY, note varchar(32)); "
            f"ALTER TABLE {table} REPLICA IDENTITY FULL; "
            f"INSERT INTO {table} SELECT i,'baseline' FROM generate_series(1,1024) AS i;"
        )
        endpoint = [
            "--pg-address",
            source_addr,
            "--pg-database",
            "ce",
            "--pg-user",
            "postgres",
            "--pg-password-file",
            password_file,
            "--pg-sslmode",
            "disable",
        ]
        snapshot = ["--pg-consistent-snapshot"]
        if args.lose_pg_wal:
            # Fix the name explicitly so the failure injection is scoped to this task.
            snapshot.extend(["--pg-slot", table, "--pg-publication", table])
    elif args.source == "mysql":
        source_sql = mysql
        version_sql = "SELECT VERSION();"
        source_table = schema + ".src"
        mapped_name = source_table
        mysql(
            f"CREATE DATABASE {schema}; CREATE TABLE {source_table}(id INT PRIMARY KEY, note VARCHAR(32));"
        )
        values = ",".join(f"({i},'baseline')" for i in range(1, 1025))
        mysql(f"INSERT INTO {source_table} VALUES " + values)
        endpoint = [
            "--mysql-address",
            source_addr,
            "--mysql-user",
            "root",
            "--mysql-password-file",
            password_file,
        ]
        snapshot = ["--mysql-consistent-snapshot"]
    elif args.source == "mssql":

        def mssql(database, sql):
            return docker(
                "exec",
                "-T",
                "mssql",
                "sh",
                "-c",
                'SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" exec /opt/mssql-tools18/bin/sqlcmd '
                '-S localhost -U sa -C -b -h -1 -W -d "$1"',
                "sqlcmd",
                database,
                sql="SET NOCOUNT ON;\nGO\n" + sql + "\nGO\n",
            )

        def source_sql(sql):
            return mssql(schema, sql)

        mssql(
            "master",
            f"CREATE DATABASE {schema};\nGO\nALTER DATABASE {schema} SET ALLOW_SNAPSHOT_ISOLATION ON;",
        )
        source_table = "dbo.orders"
        mapped_name = source_table
        source_sql(
            "EXEC sys.sp_cdc_enable_db;\nGO\n"
            "CREATE TABLE dbo.orders(id int PRIMARY KEY, note varchar(32));\n"
            "EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'orders', "
            "@role_name=NULL, @supports_net_changes=0;\n"
            "INSERT INTO dbo.orders SELECT TOP (1024) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), "
            "'baseline' FROM sys.all_objects a CROSS JOIN sys.all_objects b;"
        )
        version_sql = "SELECT CONVERT(varchar(64), SERVERPROPERTY('ProductVersion'));"
        endpoint = [
            "--mssql-address",
            source_addr,
            "--mssql-database",
            schema,
            "--mssql-user",
            "sa",
            "--mssql-tls",
            "skip-verify",
            "--mssql-password-file",
            password_file,
        ]
        snapshot = ["--snapshot", "auto"]
    else:
        capture_password = secrets.token_hex(12)
        capture_file = root / "oracle.pwd"
        capture_file.touch(mode=0o600)
        capture_file.write_text(capture_password)
        source_table, user = prepare_oracle(docker, schema, capture_password)

        def source_sql(sql):
            return oracle_sql(docker, sql, pdb=True)

        version_sql = "select version_full from v$instance;"
        mapped_name = "FREEPDB1." + source_table
        endpoint = [
            "--oracle-address",
            source_addr,
            "--oracle-service",
            "FREE",
            "--oracle-pdb",
            "FREEPDB1",
            "--oracle-user",
            user,
            "--oracle-password-file",
            str(capture_file),
        ]
        snapshot = ["--source", "logminer", "--oracle-flashback", "on"]
    mapping = root / "tables.json"
    mapping.write_text(
        json.dumps(
            {
                "tables": [
                    {
                        "source": mapped_name,
                        "target_schema": schema,
                        "target_table": "orders",
                    }
                ]
            }
        )
    )
    target(
        f"CREATE DATABASE {schema}; CREATE TABLE {schema}.orders(id INT PRIMARY KEY, note VARCHAR(32));"
    )
    common = [*endpoint, "--mapping", str(mapping)]
    sync = [
        binary,
        args.source,
        "sync",
        *common,
        *snapshot,
        "--applier-name",
        table,
        "--source-id",
        args.source + ":" + table,
        "--checkpoint-schema",
        schema,
        "--checkpoint-interval",
        "500ms",
    ]
    compare = [
        binary,
        args.source,
        "sync-cmp",
        *common,
        "--tidb-address",
        target_addr,
        "--tidb-user",
        "root",
        "--tidb-password-file",
        str(target_password_file),
        "--output-dir",
        str(root / "compare"),
    ]
    sink_env = args.source.upper() + "_APPLIER_SINK_URI"
    env[sink_env] = (
        "mysql://root:"
        + quote(target_password, safe="")
        + "@"
        + target_addr
        + "/?time-zone=UTC"
    )
    container = f"{args.project}-{table}-applier"

    def client_in_fixture(command, name=None):
        if not args.docker_linux_arm64_image:
            return command
        entry = Path(binary)
        options = [
            "docker",
            "run",
            "--rm",
            "--pull=never",
            "--platform=linux/arm64",
            "--network",
            args.project + "_default",
            "--workdir",
            str(root),
            "--volume",
            f"{entry.parent}:{entry.parent}:ro",
            "--volume",
            f"{root}:{root}",
            "--volume",
            f"{password_file}:{password_file}:ro",
        ]
        if name:
            options.extend(["--name", name, "--env", sink_env])
        return [
            *options,
            "--entrypoint",
            binary,
            args.docker_linux_arm64_image,
            *command[1:],
        ]

    def kill_worker():
        if args.docker_linux_arm64_image:
            subprocess.run(
                ["docker", "kill", container],
                check=True,
                stdout=subprocess.DEVNULL,
                timeout=30,
            )
            return 137
        worker.kill()
        return -signal.SIGKILL

    worker = None

    def start():
        nonlocal worker
        with (root / "capture.log").open("ab") as log:
            worker = subprocess.Popen(
                client_in_fixture(sync, container),
                cwd=root,
                env=env,
                stdout=log,
                stderr=subprocess.STDOUT,
            )

    def stop():
        nonlocal worker
        if worker is None:
            return
        if worker.poll() is None:
            worker.send_signal(signal.SIGINT)
            try:
                worker.wait(timeout=35)
            except subprocess.TimeoutExpired:
                kill_worker()
                worker.wait()
                raise
        worker = None

    def wait_value(query, wanted):
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            if worker.poll() is not None:
                raise RuntimeError(
                    f"capture exited {worker.returncode}; inspect {root / 'capture.log'}"
                )
            if target(query) == wanted:
                return
            time.sleep(0.5)
        raise RuntimeError("timed out waiting for " + query)

    def check(expected, name, extra=()):
        with (root / (name + ".log")).open("wb") as log:
            status = subprocess.run(
                client_in_fixture(compare + list(extra)),
                cwd=root,
                env=env,
                timeout=90,
                stdout=log,
                stderr=subprocess.STDOUT,
            ).returncode
        if status != expected:
            raise RuntimeError(f"{name}: exit {status}, expected {expected}")

    def check_wal_gap():
        if (
            pg("SHOW max_slot_wal_keep_size;") != "-1"
            or pg("SHOW wal_keep_size;") != "0"
        ):
            raise RuntimeError(
                "use a fresh PostgreSQL lab with default WAL retention settings"
            )
        slot_state = f"SELECT wal_status FROM pg_replication_slots WHERE slot_name='{table}' AND NOT active;"
        status_before = pg(slot_state)
        if status_before not in {"reserved", "extended"}:
            raise RuntimeError("expected this task's inactive slot with retained WAL")
        position_query = (
            "SELECT position_file, position_offset, commit_seq, source_commit_id "
            f"FROM {schema}.external_source_checkpoint WHERE applier_name='{table}'"
        )
        before = target(position_query)
        if not before:
            raise RuntimeError(
                "expected a durable target checkpoint before WAL injection"
            )
        row_observation = f"SELECT id,note FROM {schema}.orders ORDER BY id"
        rows_before = target(row_observation)
        gap_id = 2003
        pg(f"INSERT INTO {source_table} VALUES ({gap_id},'after-gap');")
        if pg(f"SELECT note FROM {source_table} WHERE id={gap_id}") != "after-gap":
            raise RuntimeError(
                "source transaction was not committed before WAL recycling"
            )
        pg("ALTER SYSTEM SET max_slot_wal_keep_size='0';")
        try:
            pg("SELECT pg_reload_conf();")
            deadline = time.monotonic() + 5
            while pg("SHOW max_slot_wal_keep_size;") != "0":
                if time.monotonic() >= deadline:
                    raise RuntimeError(
                        "PostgreSQL did not reload the lab WAL retention setting"
                    )
                time.sleep(0.1)
            filler = table + "_wal"
            pg(f"CREATE TABLE {filler}(id integer);")
            for index in range(8):
                pg(f"INSERT INTO {filler} VALUES ({index}); SELECT pg_switch_wal();")
                pg("CHECKPOINT;")
                if pg(slot_state) == "lost":
                    break
            else:
                raise RuntimeError(
                    "PostgreSQL did not invalidate the slot after segment rotation"
                )
            log_file = root / "wal-gap-restart.log"
            with log_file.open("wb") as log:
                failed = subprocess.run(
                    client_in_fixture(sync, container),
                    cwd=root,
                    env=env,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    timeout=30,
                )
            diagnostic = log_file.read_text(errors="replace")
            expected = (
                "lost the WAL after the checkpoint",
                "delete the checkpoint to take a new snapshot",
            )
            if not failed.returncode or not all(
                message in diagnostic for message in expected
            ):
                raise RuntimeError(
                    "expected restart to fail with the lost-WAL recovery diagnostic"
                )
            if (
                target(position_query) != before
                or target(row_observation) != rows_before
            ):
                raise RuntimeError(
                    "failed restart advanced the checkpoint or modified the target"
                )
            return {
                "slot_before": status_before,
                "slot_after": pg(slot_state),
                "restart_exit": failed.returncode,
                "diagnostic": list(expected),
                "checkpoint_before": before.split("\t"),
                "checkpoint_after": target(position_query).split("\t"),
                "target_unchanged": True,
            }
        finally:
            pg("ALTER SYSTEM RESET max_slot_wal_keep_size;")
            pg("SELECT pg_reload_conf();")

    held = None
    boundary = {}
    wal_gap = None
    checks = [
        "initial copy",
        "insert/update/delete",
        "restart and catch up",
        "detect missing and wrong values",
        "repair",
        "independent recheck",
    ]
    try:
        if args.open_transaction:
            held = OpenOracleTransaction(compose, env, source_table)
            boundary["open_write_scn"] = held.scn
        start()
        wait_value(f"SELECT COUNT(*) FROM {schema}.orders", "1024")
        if held is not None:
            wait_value(f"SELECT COUNT(*) FROM {schema}.orders WHERE id=2002", "0")
            match = re.search(
                r"\[snapshotSCN=(\d+)\] \[captureSCN=(\d+)\]",
                (root / "capture.log").read_text(),
            )
            if not match:
                raise RuntimeError(
                    "missing Oracle snapshot and capture SCNs in capture log"
                )
            snapshot_scn, capture_scn = map(int, match.groups())
            if not capture_scn <= held.scn <= snapshot_scn:
                raise RuntimeError(
                    "open transaction outside the observed mining and snapshot SCNs"
                )
            boundary.update(snapshot_scn=snapshot_scn, capture_scn=capture_scn)
            held.close(True)
            held = None
            wait_value(f"SELECT note FROM {schema}.orders WHERE id=2002", "cross-cut")
            checks.append(
                "insert held uncommitted across fixed Oracle snapshot and applied after commit"
            )
        begin = {"oracle": "", "mssql": "BEGIN TRANSACTION;\n"}.get(
            args.source, "BEGIN;\n"
        )
        source_sql(
            begin + f"UPDATE {source_table} SET note='updated' WHERE id=1;\n"
            f"DELETE FROM {source_table} WHERE id=2;\n"
            f"INSERT INTO {source_table} VALUES (2000,NULL);\nCOMMIT;"
        )
        lookup = f"SELECT COUNT(*) FROM {schema}.orders WHERE (id=1 AND note='updated') OR (id=2000 AND note IS NULL)"
        wait_value(lookup, "2")
        wait_value(f"SELECT COUNT(*) FROM {schema}.orders WHERE id=2", "0")
        if args.crash_restart:
            expected_status = kill_worker()
            if worker.wait(timeout=30) != expected_status:
                raise RuntimeError("capture was not killed by SIGKILL")
            checks.append(
                "capture SIGKILL after observing target DML and catch up on restart"
            )
        stop()
        source_sql(
            begin + f"INSERT INTO {source_table} VALUES (2001,'restart');\nCOMMIT;"
        )
        start()
        wait_value(f"SELECT note FROM {schema}.orders WHERE id=2001", "restart")
        stop()
        check(0, "post-restart")
        target(
            f"DELETE FROM {schema}.orders WHERE id=1; UPDATE {schema}.orders SET note='wrong' WHERE id=2001;"
        )
        check(1, "drift")
        check(0, "repair", ["--fix"])
        check(0, "verified")
        if args.lose_pg_wal:
            wal_gap = check_wal_gap()
            checks.append(
                "expired PostgreSQL WAL refused resume without target or checkpoint changes"
            )
    finally:
        if held is not None:
            held.close(False)
        stop()
    report = {
        "route": args.source + "-" + args.target,
        "table": table,
        "baseline_rows": 1024,
        "source_version": source_sql(version_sql),
        "target_version": target("SELECT VERSION();"),
        "binary_sha256": binary_hash(binary),
        "checks": checks,
        "final_rows": int(target(f"SELECT COUNT(*) FROM {schema}.orders")),
    }
    if boundary:
        report["oracle_scn"] = boundary
    if wal_gap:
        report["wal_gap"] = wal_gap
    if args.docker_linux_arm64_image:
        report["execution"] = {
            "platform": "linux/arm64",
            "image": args.docker_linux_arm64_image,
        }
    (root / "result.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    main()
