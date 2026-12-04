# Copyright 2026 TenSafe, Inc.
"""Oracle Free lab setup. Administrative SQL runs only inside the compose service."""
import os
import re
import selectors
import subprocess
import time


def oracle_sql(docker, sql, pdb=False):
    script = (
        "whenever oserror exit failure\nwhenever sqlerror exit failure rollback\n"
        "set echo off verify off pagesize 0 feedback off heading off define off\n"
    )
    if pdb:
        script += "alter session set container=FREEPDB1;\n"
    return docker(
        "exec",
        "-T",
        "oracle",
        "sqlplus",
        "-s",
        "/ as sysdba",
        sql=script + sql + "\nexit\n",
    )


def prepare_oracle(docker, schema, password):
    # Passwords embedded in Oracle DDL must never contain an identifier delimiter.
    if not re.fullmatch(r"[A-Za-z0-9_]+", password):
        raise ValueError("use a hex-generated password for this disposable Oracle lab")
    mode = oracle_sql(
        docker,
        "select log_mode || '/' || supplemental_log_data_min || '/' || force_logging from v$database;",
    )
    if mode != "ARCHIVELOG/YES/YES":
        raise RuntimeError(
            "prepare the disposable Oracle redo settings in the lab README first: "
            + mode
        )
    owner = schema.upper()
    user = "C##" + owner
    oracle_sql(
        docker,
        f"""create user {user} identified by "{password}" container=all;
        grant create session, set container, logmining, select any transaction, flashback any table, select any table, select_catalog_role to {user} container=all;
        grant execute on sys.dbms_logmnr to {user} container=all;
        grant select on sys.v_$logmnr_contents to {user} container=all;
        grant select on sys.v_$logmnr_logs to {user} container=all;""",
    )
    table = owner + ".ORDERS"
    oracle_sql(
        docker,
        f"""create user {owner} no authentication quota unlimited on users;
        create table {table}(id number(9) primary key, note varchar2(32));
        alter table {table} add supplemental log data (all) columns;
        insert into {table} select level,'baseline' from dual connect by level <= 1024;
        commit;""",
        pdb=True,
    )
    return table, user


class OpenOracleTransaction:
    """Hold real redo across the snapshot and release the transaction on demand."""

    def __init__(self, compose, env, table):
        self.process = subprocess.Popen(
            compose + ["exec", "-T", "oracle", "sqlplus", "-s", "/ as sysdba"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            env=env,
            bufsize=0,
        )
        self.scn = None
        try:
            self.send(
                "whenever sqlerror exit failure rollback\n"
                "set heading off feedback off pagesize 0\n"
                "alter session set container=FREEPDB1;\n"
                f"insert into {table} values (2002,'cross-cut');\n"
                "select 'CE_OPEN_' || to_char(current_scn) || '_END' from v$database;\n"
            )
            self.scn = self.wait_for_open_scn()
        except BaseException:
            self.close(False)
            raise

    def send(self, sql):
        self.process.stdin.write(sql.encode())
        self.process.stdin.flush()

    def wait_for_open_scn(self):
        output = b""
        end = time.monotonic() + 30
        with selectors.DefaultSelector() as selector:
            selector.register(self.process.stdout, selectors.EVENT_READ)
            while end > time.monotonic() and selector.select(
                max(0, end - time.monotonic())
            ):
                chunk = os.read(self.process.stdout.fileno(), 4096)
                if not chunk:
                    break
                output += chunk
                match = re.search(rb"CE_OPEN_(\d+)_END", output)
                if match:
                    return int(match.group(1))
        raise RuntimeError("Oracle did not acknowledge the uncommitted test insert")

    def close(self, commit):
        try:
            if self.process.poll() is None:
                self.send("exit success " + ("commit" if commit else "rollback") + "\n")
            rc = self.process.wait(timeout=30)
            if commit and rc:
                raise RuntimeError(
                    "Oracle could not commit the transaction spanning the snapshot"
                )
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
            raise
        finally:
            self.process.stdin.close()
            self.process.stdout.close()
