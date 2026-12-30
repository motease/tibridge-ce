# TiBridge CE

[简体中文](README.zh.md) · English

TiBridge CE is the open-source edition of TiBridge DTS. Use the web console to copy database tables once or keep them in sync with log-based change data capture (CDC). Compare source and target rows before cutover.

[Docker Compose](#docker-compose) · [Linux installer](#linux-installer) · [Releases](https://github.com/motease/tibridge-ce/releases) · [Tested database pairs (Chinese)](engine/COMPATIBILITY.md)

For an existing baseline, see [incremental-only replication, start positions and rollback (Chinese)](docs/incremental-rollback.zh.md).

## Try a migration to TiDB

**[MySQL → TiDB: replicate two orders](#replicate-orders-from-mysql-to-tidb).** Copy the first order, insert a second one on MySQL, then query TiDB to verify that CDC picked it up.

For other sources, follow the step-by-step guides in Chinese: [PostgreSQL → TiDB](docs/migrate-postgresql-to-tidb.zh.md) · [SQL Server → TiDB](docs/migrate-sqlserver-to-tidb.zh.md) · [Oracle → TiDB](docs/migrate-oracle-to-tidb.zh.md).

Migrating **from** TiDB? See the [TiDB source examples](engine/tests/ce/tidb-source/README.md). Supported types and setup requirements vary by database pair.

## Features

- **Schema migration and mapping.** Use existing target tables or have TiBridge create them from the mapping. You can rename tables and columns. Support for column types, primary keys, indexes, and defaults depends on the database pair.
- **Full copy and ongoing replication.** Run a one-time copy or choose log-based CDC to replicate inserts, updates, and deletes after the initial copy. Full-copy speed and reader concurrency are configurable.
- **Monitoring and recovery.** View schema preparation, full copy, and ongoing replication by table. Resume an interrupted task when its checkpoint and the corresponding source logs are available.
- **Data comparison and repair.** Compare selected tables or rows using filters. Once you confirm the source is authoritative, repair target differences within the same scope.

## Add a table to a running task

In a running log-based CDC task, open **Task configuration**, click **Add table**, select one source table and verify the mapping. Click **Add and start sync**. Repeat for each additional table. Existing tables continue streaming while the new table takes its own snapshot and streams changes from that position.

- Incremental-only and reverse tasks preserve an existing baseline and cannot start a snapshot for a new table. Finish pending table handoffs before creating a linked reverse task so that its mapping covers every table.
- Use a dedicated, empty target. Automatic creation can create missing tables. For existing-table or custom DDL tasks, prepare the new target first. Custom DDL applies to the original tables. Full resync clears the added tables while preserving their pre-existing definitions.
- Each addition starts with its own process and checkpoint. Budget for connections and log retention. PostgreSQL needs an extra replication slot and WAL sender per added table. Changes across processes may become visible at different times.
- Once the new table’s snapshot and changes through the handoff point are durable, the original process takes over without stopping existing tables. The handoff depends on the source. The configured destination and column mappings stay in effect. Restart pre-upgrade processes once to load this feature.
  - **MySQL** uses the server identity and binlog file and offset. **PostgreSQL 11+** checks the WAL position and publication membership. Under sustained writes, the temporary reader selects a commit and waits for a durable target checkpoint before handoff. The temporary slot and publication are then released.
  - **SQL Server** verifies the CDC capture instance and database identity and merges reads at a complete LSN window. **Oracle** checks both the committed SCN and the redo still needed by open transactions before expanding the LogMiner query. Fixed-SCN snapshots use the durable target window for handoff and retain the original mining buffer across restarts.
  - **TiDB** transfers local supervision to the original process when the new changefeed has caught up to the recorded TSO. Remote changefeeds and their checkpoints remain separate. Adding a table does not pause or rewrite the original feed.
- Use ordinary tables with stable schemas. A table keeps its own reader until the engine proves a safe boundary. Special modes such as MySQL GTID failover, PostgreSQL ordered commit and incompatible creation policies keep separate readers. Oracle object isolation hands additions to the primary capture only. Single-table retries remain independent. Fixed-SCN fusion can also take over LOB tables with a validated commit-time read key. Changes spanning separate streams may reach the target at different times.
- All tables appear together under **Sync progress** and **Task configuration**. Progress and write counts cover the whole task. Checkpoints appear per worker. Retry a failed table from its row. You can cancel an addition that failed preflight before its first launch. Pausing, resuming, stopping or deleting the task also controls its added tables.
- Manual comparison selects all tables by default and lets you choose a subset. Scheduled comparisons include added tables. Repairs and rechecks use the previous selection. Cloning copies every table into the new task’s initial mapping and leaves runtime state and checkpoints behind.
- **Full resync** clears the listed targets and their checkpoints. Pause or stop the task and review the affected tables and schema handling before confirming. Each worker takes a fresh snapshot and resumes streaming from its new checkpoint.

## Quick start

Choose either deployment option. The host must be able to reach both databases. With Docker, check connectivity from the container as well.

### Linux installer

On a Linux host running systemd, use the full installer and its matching `.sha256` file. Check the [release page](https://github.com/motease/tibridge-ce/releases) or run `make package` from the root of the `v1.2.0` branch on the target architecture and use the files in `dist/`. The example uses the x86_64 (amd64) installer. On aarch64 (arm64), set `pkg=tibridge-v1.2.0-linux-arm64.tar.gz` instead.

```sh
pkg=tibridge-v1.2.0-linux-amd64.tar.gz
sha256sum -c "$pkg.sha256" &&
  tar -xzf "$pkg" &&
  cd "${pkg%.tar.gz}"
```

Set `INITIAL_ADMIN_USERNAME` and `INITIAL_ADMIN_PASSWORD` in `tibridge.conf`, then run the installer. See the [installation and upgrade guide (Chinese)](deploy/package/README.md) for external metadata databases, upgrades, and service logs.

```sh
chmod 600 tibridge.conf
sudo ./install.sh
```

### Docker Compose

Save the [v1.2.0 Compose template](https://raw.githubusercontent.com/motease/tibridge-ce/8391be689a0d529c3ebca7a25afdbda83b5cc1ef/deploy/docker/docker-compose.yaml) as `docker-compose.yaml` on the Linux host. Create `.env` in the same directory. Replace the password placeholder with at least eight characters, including uppercase and lowercase letters and a digit. Keep the username out of the password.

Run `uname -m` on the host. The example selects x86_64 (amd64) by default. For `aarch64` (arm64), comment out the first `TIBRIDGE_IMAGE` line and uncomment the second.

```dotenv
# x86_64 (amd64)
TIBRIDGE_IMAGE=registry.cn-hangzhou.aliyuncs.com/tibridge/tibridge-ce:v1.2.0
# aarch64 (arm64)
# TIBRIDGE_IMAGE=registry.cn-hangzhou.aliyuncs.com/tibridge/tibridge-ce:v1.2.0-arm64
INITIAL_ADMIN_USERNAME=admin
INITIAL_ADMIN_PASSWORD='replace-with-your-password'
```

Check the output of `docker compose config --images` before starting the service.

```sh
chmod 600 .env
docker compose config -q &&
  docker compose pull &&
  docker compose up -d &&
  docker compose ps
```

By default, SQLite metadata and task state persist in `./data`. Use `DATA_DIR` in `.env` to set a different storage path, and `WEB_HOST` and `WEB_PORT` to change the listen address and port.

#### Upgrade an existing Compose deployment

1. Pause running tasks in the console and verify their saved checkpoints. Back up the existing `.env`, data directory, and metadata database. Back up an external metadata database separately.
2. In the original deployment directory, change only `TIBRIDGE_IMAGE` in `.env`. Keep `DATA_DIR` and the database connection settings unchanged. Check the image with `docker compose config --images`, then run `docker compose pull && docker compose up -d`.
3. Check the version and readiness from inside the container. These commands use the container port `8080` even if you changed `WEB_PORT` on the host.

```sh
docker compose exec -T tibridge wget -qO- http://127.0.0.1:8080/api/health
docker compose exec -T tibridge wget -qO- http://127.0.0.1:8080/api/ready
```

Verify that `version` matches the intended release and that both `status` and `ticdc` report `ready`. Sign in and check the existing tasks and checkpoints before resuming replication. If the task list is unexpectedly empty, check the data mount and metadata connection before creating any tasks.

### Check readiness and sign in

On the host, run `curl -fsS http://127.0.0.1:8080/api/ready`. When `status` and `ticdc` both report `ready`, open [http://127.0.0.1:8080](http://127.0.0.1:8080) and sign in with the administrator account you configured.

## Replicate orders from MySQL to TiDB

Use MySQL 8.4 and TiDB test instances. On MySQL, enable binary logging, set `binlog_format=ROW`, `binlog_row_image=FULL`, and `binlog_row_metadata=FULL`, and leave `binlog_row_value_options` empty. Create the `sales_demo` database on TiDB. In your MySQL test database, create an InnoDB table with a primary key and insert a row.

```sql
CREATE TABLE orders (id INT PRIMARY KEY, note VARCHAR(32)) ENGINE=InnoDB;
INSERT INTO orders (id, note) VALUES (1, 'initial order');
```

1. Add MySQL and TiDB connections under **连接管理 (Connection management)**. The MySQL account needs global replication privileges and permission to read and lock source tables. The TiDB account needs to create, read, and write tables in the target database and in `tidb_cdc`, the default checkpoint database.
2. Open **数据同步 → 同步任务 → 新建同步任务 (Data synchronization → Replication tasks → New task)**. Select MySQL and **日志 CDC (Log CDC)**. Select TiDB as the target and choose **TiCDC 自动建表 (Automatic table creation)**.
3. Under **对象与确认 (Objects and review)**, select `orders` and map it to `sales_demo.orders`. Create the task and start it manually.
4. When the task details show that the full copy is complete, run `SELECT id, note FROM sales_demo.orders ORDER BY id;` on TiDB. It should return `id = 1`. Then run `INSERT INTO orders (id, note) VALUES (2, 'new order');` on MySQL. Once replication catches up, repeat the TiDB query. It should return both rows.

![Task details with schema, full copy, and incremental replication progress](docs/images/sync-img-4.png)

## Build from source

Use the Go toolchain specified in [engine/go.mod](engine/go.mod), GNU Make, Node.js 20, and npm. From the repository root, run `make build` to build the engine and web console or `make test` to run tests. On a Linux host of the target architecture, `make package` writes the installer and checksum to `dist/`.

## Documentation

- [Database compatibility and source requirements](engine/COMPATIBILITY.md)
- [Replication, comparison, and repair examples](engine/tests/ce/ordinary-tables/README.md)

## Community and license

TiBridge CE is maintained by TenSafe and its engine is based on PingCAP TiCDC. [Apache License 2.0](LICENSE) · [Trademark policy](TRADEMARK.md) · [Engine NOTICE](engine/NOTICE) · [Web NOTICE](web/NOTICE)

[Report a security issue privately (Chinese)](SECURITY.md)

TiBridge QQ group **163978436**

![QR code for TiBridge QQ group 163978436](docs/images/qq-group-qrcode.svg)
