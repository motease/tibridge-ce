# TiBridge CE

[简体中文](README.zh.md) · English

TiBridge CE is the open-source edition of TiBridge DTS. It copies tables between MySQL, Oracle, SQL Server, PostgreSQL, and TiDB. A task can migrate existing rows once or continue replicating inserts, updates, and deletes after the initial snapshot. In the web console you can map tables and columns, track progress by table, resume a task from its checkpoint, and compare and repair data.

[Features](#features) · [Quick start](#quick-start) · [Your first replication task](#your-first-replication-task) · [Database compatibility](engine/COMPATIBILITY.md) · [Build from source](#build-from-source)

## Features

- **Schema migration.** TiBridge maps column types, primary keys, indexes, generated IDs, comments, and defaults to the target database. The mappings available depend on the source and target. When a definition cannot be copied, the task reports the affected object.
- **Snapshot and ongoing replication.** The source can keep accepting writes during the initial copy. On PostgreSQL, for example, TiBridge reads the selected tables from a consistent snapshot while a logical replication slot retains subsequent changes. Once the copy finishes, replication continues from the corresponding WAL position. Choose snapshot-only mode for a one-time migration.
- **Table and column mapping.** A MySQL table named `orders` can be replicated to `sales_orders` in TiDB, with different column names if needed. TiBridge checks column and key definitions before writing to an existing target table. If it creates the table, it reads the definition back and checks it against the mapping.
- **Snapshot speed and parallelism.** Each task can use 1, 2, 4, or 8 snapshot readers, with one reader by default. For a TiDB source, four readers can copy up to four tables at a time. You can also slow the copy by adding a pause between batches during peak hours.
- **Checkpoint recovery.** For external sources, TiBridge records the source position of transactions confirmed by the target. A task can resume from that position while its mapping, checkpoint, and corresponding source logs are available.
- **Per-table progress.** The task view shows schema preparation, snapshot copying, and ongoing replication separately. Empty tables count as complete once copied. If schema preparation fails, you can inspect the error for each affected table.
- **Compare and repair.** Select a table and filters for a comparison. A repair uses the same selection. The [ordinary-table example](engine/tests/ce/ordinary-tables/README.md) walks through deleting one target row, changing another, and comparing the tables again after repair.

## Quick start

### Install the Linux package

The package includes both engine binaries, the web service, and the frontend. The example below uses the `v1.0.0` amd64 package on a Linux host running systemd. To build a package yourself, see [Build from source](#build-from-source).

Place the archive and its matching `.sha256` file in the same directory, then run:

```sh
pkg=tibridge-v1.0.0-linux-amd64.tar.gz
sha256sum -c "$pkg.sha256" &&
  tar -xzf "$pkg" &&
  cd "${pkg%.tar.gz}"
```

Set `INITIAL_ADMIN_USERNAME` and `INITIAL_ADMIN_PASSWORD` in `tibridge.conf` before installation. The default SQLite metadata database lives at `/opt/tibridge-ce/data/metadata.db`. To use an existing MySQL or PostgreSQL database for metadata, enter its connection settings in the same file. See the [installation and upgrade guide (Chinese)](deploy/package/README.md).

```sh
chmod 600 tibridge.conf
sudo ./install.sh
curl -fsS http://127.0.0.1:8080/api/ready
```

When both `status` and `ticdc` read `ready`, open `http://127.0.0.1:8080` on the host and sign in with the account you configured.

### Run with Docker Compose

Run `make docker-image` from the repository root on a Linux host of the target architecture. Copy [docker-compose.yaml](deploy/docker/docker-compose.yaml) to your deployment directory. In that copy, use the following entry under the service's `environment` section to read the administrator password from `.env`:

```yaml
DBNGINX_WEB_INITIAL_ADMIN_PASSWORD: "${INITIAL_ADMIN_PASSWORD:?Set INITIAL_ADMIN_PASSWORD in .env}"
```

Create a `.env` file in the same directory. Choose a password of at least eight characters containing uppercase and lowercase letters and a digit, and leave the username out of the password.

```dotenv
# arm 64: registry.cn-hangzhou.aliyuncs.com/tibridge/tibridge-ce:v1.0.0-arm64
TIBRIDGE_IMAGE=registry.cn-hangzhou.aliyuncs.com/tibridge/tibridge-ce:v1.0.0
INITIAL_ADMIN_USERNAME=admin
INITIAL_ADMIN_PASSWORD='<your chosen password>'
WEB_HOST=127.0.0.1
WEB_PORT=8080
DATA_DIR=/srv/tibridge/data
```

```sh
chmod 600 .env
sudo install -d -m 700 -o 10001 -g 10001 /srv/tibridge/data
docker compose --env-file .env -f docker-compose.yaml up -d
docker compose --env-file .env -f docker-compose.yaml ps
```

Open `http://127.0.0.1:8080` on the host. To allow access from your LAN, set `WEB_HOST` to the host's LAN address. The container mounts `DATA_DIR` at `/var/lib/tibridge`. It stores platform metadata in `metadata.db` and task files and logs under `engine/`. If you move the host directory, move its contents too and keep it writable by UID 10001.

For an external metadata database, set `DB_DRIVER` to `mysql` or `pgsql` and supply `DB_DSN`. Set `PROMETHEUS_URL` to use an existing Prometheus server, or `TIBRIDGE_IMAGE` to use a different image tag. Run the same `up -d` command after editing these settings. Once the administrator account exists, change its password in the web console.

## Your first replication task

This example copies a MySQL table to TiDB and continues reading changes from the MySQL binlog. Use an InnoDB test table with a primary key. Enable binary logging on the source and set `binlog_format=ROW` and `binlog_row_image=FULL`.

1. Open **Connection management** (连接管理) and add the MySQL and TiDB connections.
2. Go to **数据同步 → 同步任务 → 新建同步任务** to create a task. Select MySQL as the source. Choose a saved connection or enter the details, then select **日志 CDC** to continue reading the binlog after the snapshot.
3. Select TiDB as the target. For an existing table, select **使用已有表** and check that the column types and primary key match the mapping. To create the table automatically, select **TiCDC 自动建表**.
4. Under **对象与确认**, select the test table and review the target database, table name, and column mappings. Click **创建同步任务**. The task starts in the stopped state. Start it to check permissions, prepare the target, and begin copying.
5. Wait for the snapshot to finish. Insert a row with a new primary key on the source, then query the target for that key. To compare the whole table, pause writes to the source table and let the target catch up. If you run a repair, confirm that the source is authoritative and repeat the comparison afterward.

## Screenshots

![Connection management](docs/images/connection-img-1.png)
![Replication tasks, screen 1](docs/images/sync-img-1.png)
![Replication tasks, screen 2](docs/images/sync-img-2.png)
![Replication tasks, screen 3](docs/images/sync-img-3.png)
![Replication tasks, screen 4](docs/images/sync-img-4.png)
![Monitoring](docs/images/monitor-img-1.png)
![Data comparison, screen 1](docs/images/validation-img-1.png)
![Data comparison, screen 2](docs/images/validation-img-2.png)
![Data comparison, screen 3](docs/images/validation-img-3.png)
![Data comparison, screen 4](docs/images/validation-img-4.png)

## Build from source

Run the following commands from the repository root. You need the Go toolchain specified in [engine/go.mod](engine/go.mod) (currently 1.26.8), GNU Make, Node.js 20, and npm. Building the engine on macOS also requires a C compiler.

```sh
make build
make test
```

Use `make test-engine` or `make test-web` to test one component. For CLI use, run `make engine` and keep the resulting `cdc` and `cdc-source` binaries together when deploying them. Each source has separate help for replication and comparison:

```sh
./engine/bin/ce/cdc source mysql sync --help
./engine/bin/ce/cdc source mysql sync-cmp --help
```

Use `make web` to build the console alone. For a local trial on Linux, build both components, then start the web service from the repository root:

```sh
DBNGINX_WEB_TICDC_BINARY="$PWD/engine/bin/ce/cdc" \
DBNGINX_WEB_TICDC_DATA_DIR="$PWD/web/backend/ticdc-data" \
./web/dist/tibridge-web -ui-dir "$PWD/web/frontend/dist"
```

This local setup keeps administrator accounts and platform settings in memory by default. For persistent storage, follow the [installation guide (Chinese)](deploy/package/README.md).

Run `make package` on a Linux amd64 or arm64 host to write a `.tar.gz` archive and its SHA-256 checksum to `dist/`. The release version comes from [VERSION](VERSION). To override it for one build, run `make package PACKAGE_VERSION=v1.0.1`.

## Source layout

| Directory | Contents |
| --- | --- |
| [engine/cmd/](engine/cmd/) | Entry points for `cdc` and `cdc-source` |
| [engine/pkg/externalsource/](engine/pkg/externalsource/) | Table snapshots, log capture, mappings, and data comparison |
| [engine/pkg/sink/sqltarget/](engine/pkg/sink/sqltarget/) | Target database writers and SQL dialects |
| [web/backend/](web/backend/) | Task lifecycle, runtime status, and management API |
| [web/frontend/](web/frontend/) | Vue console and frontend tests |
| [deploy/](deploy/) | Linux packaging, systemd installation, Docker image, and Compose configuration |

## Community and license

For questions, feature requests, and feedback, join the TiBridge QQ group **163978436**.

TenSafe maintains TiBridge CE. The replication engine is based on PingCAP TiCDC. TiBridge CE is licensed under the [Apache License 2.0](LICENSE). See the [trademark policy](TRADEMARK.md), [Engine NOTICE](engine/NOTICE), and [Web NOTICE](web/NOTICE) for trademark terms and third-party attributions.
