<!-- Copyright 2026 TenSafe, Inc. -->

# TiBridge 普通表实库冒烟

本用例仅操作 compose.yaml 指定的隔离环境。使用 Python 3、Docker Compose、与所选路线对应的数据库镜像及本次构建的 TiBridge 普通表二进制。需要宿主机能访问绑定到 127.0.0.1 的动态端口。两端测试连接只用于本机实验。

在 Engine 源码根目录执行。每条路线使用一个新实验目录和 Compose 项目。任务、源表和目标 schema 使用随机名称。生成的口令和原始日志保留在私有临时目录。

### 初始化专用实验

源码试装先运行 `make -C .. ce_tables`（在 `engine/` 下执行），将 `CE_TABLES_BINARY` 指向 `"$PWD/bin/ce/cdc-source"`。运行包试装将该变量设为同版归档解出的 `bin/cdc-source` 绝对路径。随后，每条路线分别初始化新的专用实验。

```bash
: "${CE_TABLES_BINARY:?请先指定同版 cdc-source 的路径}"
lab=$(mktemp -d)
chmod 700 "$lab"
openssl rand -hex 16 | sed 's/^/Ce!/' > "$lab/password"
chmod 600 "$lab/password"
export CE_LAB_PASSWORD="$(cat "$lab/password")"
project="tibridge-ce-$(openssl rand -hex 8)"
suite=tests/ce/ordinary-tables
```

### PostgreSQL → MySQL 自助样例

```bash
docker compose -p "$project" -f "$suite/compose.yaml" up -d pg mysql
# 等待两个数据库就绪，MySQL 初始化需要一段时间
until docker compose -p "$project" -f "$suite/compose.yaml" exec -T pg pg_isready -U postgres >/dev/null; do sleep 2; done
until docker compose -p "$project" -f "$suite/compose.yaml" exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -NB -e "SELECT 1"' >/dev/null 2>&1; do sleep 2; done
python3 -B "$suite/smoke.py" --binary "$CE_TABLES_BINARY" --project "$project" --password-file "$lab/password" --results "$lab/run"
cat "$lab/run/result.json"
docker compose -p "$project" -f "$suite/compose.yaml" down -v
unset CE_LAB_PASSWORD
```

先装载 1,024 行，再在源库执行 INSERT、UPDATE、DELETE，停止采集后写一行并恢复。停写后在目标故意删一行、改错一行，分别要求比较、修复和独立复验返回 1、0、0。报告记录真实数据库版本和二进制 SHA-256。可追加 `--crash-restart` 在观察到目标 DML 后强杀采集。全量期间跨切点写入、掉线和 TLS 分项验收。PostgreSQL → MySQL 的两个提交边界见 [提交边界用例](COMMIT-BOUNDARY.md)。

同一套断言也接受 `--source postgres --target tidb` 和 `--source mysql --target tidb`。重复初始化并执行 `docker compose -p "$project" -f "$suite/compose.yaml" --profile tidb up -d pg mysql tidb`。执行 `docker compose -p "$project" -f "$suite/compose.yaml" exec -T mysql mysql -htidb -P4000 -uroot -NB -e "SELECT VERSION()"` 确认 TiDB SQL 可用。PostgreSQL 作源时也先确认 `pg_isready`。该 TiDB 使用单节点 unistore，仅用于下游 SQL 写入验证。

## MySQL 5.7.26 → TiDB

在新的专用实验目录和 Compose 项目中运行以下命令。等待两个数据库就绪后运行冒烟测试，验证全量复制、增量写入以及强制终止后的检查点续跑。

```bash
docker compose -p "$project" -f "$suite/compose.yaml" -f "$suite/compose.mysql57.yaml" up -d mysql tidb
python3 -B "$suite/smoke.py" --source mysql --target tidb --crash-restart --binary "$CE_TABLES_BINARY" --project "$project" --password-file "$lab/password" --results "$lab/run"
docker compose -p "$project" -f "$suite/compose.yaml" -f "$suite/compose.mysql57.yaml" down -v
```

## PostgreSQL WAL 回收

只在新建的隔离 PostgreSQL/MySQL 容器上，在 PostgreSQL → MySQL 命令末尾追加 `--lose-pg-wal` 后再执行清理。脚本先确认本用例的非活动逻辑复制槽仍保留 WAL，再写入一条等待复制的数据。脚本会临时限制 PostgreSQL 的槽 WAL 保留，轮转日志并执行检查点，直到本用例的复制槽确实变为 `lost`。续跑必须明确报错，目标表和位点保持原值。脚本结束时恢复全局保留设置，已经丢失的本用例复制槽仍须重建。该用例会调整实验 PostgreSQL 全局配置并回收 WAL；生产库、共享库和具有其他任务的实验库禁止使用。

发生相同故障时先保留日志和检查点并确认源数据，创建新的复制槽、任务和目标表做全量重建及独立核对；验证后才切换下游。

## Oracle → TiDB

仅在可重启的专用 Oracle Free 容器上执行下面的初始化。先重复专用实验初始化，取得本次的 `$project`、`$lab` 和 `CE_LAB_PASSWORD`。使用独立 PDB 用户和随机捕获账号。首次启动可能需要数分钟。同一项目中的 MySQL 仅作为 TiDB 的 SQL 客户端。

```bash
docker compose -p "$project" -f "$suite/compose.yaml" --profile oracle --profile tidb up -d --wait oracle tidb mysql
docker compose -p "$project" -f "$suite/compose.yaml" exec -T oracle sqlplus -s '/ as sysdba' <<'SQL'
whenever sqlerror exit failure
select log_mode, supplemental_log_data_min, force_logging from v$database;
exit
SQL
```

对新建且返回 `NOARCHIVELOG / NO / NO` 的实验实例执行下面命令。已完成配置的实例跳过此步骤。

```bash
docker compose -p "$project" -f "$suite/compose.yaml" exec -T oracle sqlplus -s '/ as sysdba' <<'SQL'
whenever sqlerror exit failure
shutdown immediate
startup mount
alter database archivelog;
alter database open;
alter database add supplemental log data;
alter database force logging;
exit
SQL
python3 -B "$suite/smoke.py" --binary "$CE_TABLES_BINARY" --project "$project" --password-file "$lab/password" --source oracle --target tidb --results "$lab/oracle"
```

`oracle_lab.py` 在容器内建表、开启全列补充日志并给捕获账号授权。采集命令使用 CDB 服务 `FREE`、PDB `FREEPDB1`、`--source logminer --oracle-flashback on`。Oracle Free 由使用方按镜像所附条款取得，不随 CE 打包。可在一次新的运行中追加 `--open-transaction --crash-restart`，覆盖快照前未提交的插入，以及观察到目标 DML 后终止采集进程的恢复。

## SQL Server → TiDB

专用 SQL Server 2022 Developer 容器启用 SQL Agent。启动该 profile 时使用 Microsoft 镜像的开发测试许可。以下命令在本机回环端口运行。镜像为 linux/amd64，其他架构需支持模拟执行。先重复专用实验初始化，其口令满足 SQL Server 强度要求。仅在本次创建的独立项目运行。

```bash
docker compose -p "$project" -f "$suite/compose.yaml" --profile mssql --profile tidb up -d --wait mssql tidb mysql
python3 -B "$suite/smoke.py" --binary "$CE_TABLES_BINARY" --project "$project" --password-file "$lab/password" --source mssql --target tidb --results "$lab/mssql"
```

脚本在独立库开启 SNAPSHOT ISOLATION、库级和表级 CDC，映射文件填 `dbo.orders`。本机实验使用 `sa` 与 `skip-verify`，生产证书验证和最小权限需要单独验收。清理时使用该实验的项目名和全部已启动的 profiles：

```bash
docker compose -p "$project" -f "$suite/compose.yaml" --profile '*' down -v
unset CE_LAB_PASSWORD
```
