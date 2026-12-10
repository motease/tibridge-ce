# 使用 TiBridge CE 从 Oracle 迁移到 TiDB

使用开源的 TiBridge CE，可以一次性复制 Oracle 普通表，也可以在复制完成后持续同步变更。[TiBridge CE 项目](https://github.com/motease/tibridge-ce)

下面以订单表为例，在 TiBridge CE 中把 Oracle PDB `FREEPDB1` 下的 `TBC1201E7A4.ORDERS` 迁到 TiDB 的 `sales_mig.orders`。

迁移期间 Oracle 还要接受写入时，选**日志 CDC**。Engine 先按同一个系统变更号（SCN）读取各表，再通过 LogMiner 把已提交的新增、修改和删除写入 TiDB。全量和增量在同一个任务里完成。

只搬一次数据，选**全量同步**。这种模式用普通 SQL 逐表读取，复制结束后任务退出。各表可能读到不同时刻的数据。如果这些表必须对应同一业务时点，应先停写，等在途事务结束后再复制，直到核对完成。以后要持续同步，需新建日志 CDC 任务并重新建立基线。

## 迁移架构

![Oracle 到 TiDB 的迁移架构：Engine 通过 Flashback 和 LogMiner 将全量和增量写入同一张订单表，任务状态保存在部署主机，检查点保存在 TiDB。](images/oracle-to-tidb-architecture.zh.svg)

Web 负责配置和启停任务，Engine 连接两端数据库。任务中断后能否接着跑，取决于本地任务状态、TiDB 检查点，以及 Oracle 是否还保留该位点所需的日志。

## 1. 核对表结构

选择有主键或有稳定唯一键的普通表，迁移期间暂停这些表的 DDL。应用用到的视图、存储过程、包、触发器和独立序列，需要单独适配，在切换前验证。

下表是 Oracle 11g 自动建表的实测结果。正式迁移前，用业务数据走一遍全量复制和增删改，重点检查金额、时间和大对象。

| Oracle 声明 | TiDB 建表结果 | 需要核对的值 |
| --- | --- | --- |
| `NUMBER(10,0)`、`NUMBER(18,4)` | `BIGINT`、`DECIMAL(18,4)` | 按主键回读大整数、负数和带小数的金额。 |
| 未指定精度的 `NUMBER` | `DECIMAL(65,30)` | 检查业务值的整数位和小数位能否放入目标列，尤其要检查键值。 |
| `DATE`、`TIMESTAMP(9)` | `DATETIME`、`DATETIME(6)` | Oracle 的 `DATE` 含时分秒。依赖纳秒的业务需先确定精度处理方式。 |
| `TIMESTAMP WITH TIME ZONE` | `DATETIME(6)` | 目标列不保留原时区。选取偏移量不同的记录，核对应用读到的时间。 |
| `CLOB`、`BLOB` | `LONGTEXT`、`LONGBLOB` | 用代表性大小的数据分别验证全量值和增量更新后的长度、内容。 |
| `LONG RAW` | 自动建表失败 | 决定该列如何转换，或确认业务允许排除该列，再试迁这张表。 |

## 2. 环境准备

在能访问 Oracle 监听服务和 TiDB SQL 端口的 Linux 主机上，任选下面一种方式安装 TiBridge CE。Oracle 源连接使用普通 TCP，应走受控网络。使用 Docker 时，还要确认容器内能解析并访问两个数据库地址。以下以 `v1.0.0`、SQLite 元数据库和本机 `8080` 端口为例。

### 方式一：使用 Linux 二进制包（bin）

**准备安装包。** 以下步骤使用含 `install.sh`、前端页面和 `tibridge.conf` 的完整 Linux 安装包。将安装包和配套的 `.sha256` 放在同一目录。若手头只有发布页的 `-bin.tar.gz`，其中只有三个可执行文件；需要使用下列安装脚本时，可先按[打包说明](https://github.com/motease/tibridge-ce/blob/67bd8c78b2625a173f00b37bd7195436ba893ce7/deploy/package/README.md#从源码打包)生成完整包。[v1.0.0 发布包](https://github.com/motease/tibridge-ce/releases/tag/v1.0.0)

```sh
# Run this in the directory containing the full installer archive and its SHA-256 file.
pkg=tibridge-v1.0.0-linux-amd64.tar.gz
sha256sum -c "$pkg.sha256" &&
  tar -xzf "$pkg" &&
  cd "${pkg%.tar.gz}"
```

打开 `tibridge.conf`，填写首次登录使用的 `INITIAL_ADMIN_USERNAME` 和 `INITIAL_ADMIN_PASSWORD`。默认使用 SQLite，元数据库位于 `/opt/tibridge-ce/data/metadata.db`。需要使用已有的 MySQL 或 PostgreSQL 实例时，在同一文件里配置连接。具体参数见[安装与升级说明](https://github.com/motease/tibridge-ce/blob/main/deploy/package/README.md)。

```sh
chmod 600 tibridge.conf
sudo ./install.sh
curl -fsS http://127.0.0.1:8080/api/ready
```

返回的 `status` 和 `ticdc` 都是 `ready` 时，在本机浏览器打开 `http://127.0.0.1:8080`，用刚才配置的账号登录。[完整安装包的安装步骤](https://github.com/motease/tibridge-ce/blob/a0a13be127c109c985db1c7009fa7329cd543064/deploy/package/README.md#安装)

### 方式二：使用 Docker Compose

在装有 Docker Engine 和 Compose 插件的 Linux 主机上执行 `docker compose version`。镜像已经包含 Web 页面和同步引擎。创建部署目录，下载项目的 Compose 文件。`v1.0.0` 模板中的管理员密码变量需改为 Compose 支持的必填写法，下面的 `sed` 命令只改这一行。[项目 Compose 模板](https://github.com/motease/tibridge-ce/blob/v1.0.0/deploy/docker/docker-compose.yaml)

```sh
mkdir -p "$HOME/tibridge-compose" && cd "$HOME/tibridge-compose"
curl -fL -o docker-compose.yaml https://raw.githubusercontent.com/motease/tibridge-ce/v1.0.0/deploy/docker/docker-compose.yaml &&
  sed -i '/^[[:space:]]*DBNGINX_WEB_INITIAL_ADMIN_PASSWORD:/c\      DBNGINX_WEB_INITIAL_ADMIN_PASSWORD: "${INITIAL_ADMIN_PASSWORD:?Set INITIAL_ADMIN_PASSWORD in .env}"' docker-compose.yaml
sudo install -d -m 700 -o 10001 -g 10001 /srv/tibridge/data
umask 077
touch .env && chmod 600 .env
```

编辑同目录的 `.env`，把密码占位符替换成实际密码。下例为 amd64，arm64 主机将镜像标签改为 `v1.0.0-arm64`。容器以 UID/GID `10001:10001` 运行，宿主机的 `/srv/tibridge/data` 挂载到容器内的 `/var/lib/tibridge`，用于保存元数据库、任务状态和日志。

```dotenv
TIBRIDGE_IMAGE=registry.cn-hangzhou.aliyuncs.com/tibridge/tibridge-ce:v1.0.0
INITIAL_ADMIN_USERNAME=admin
INITIAL_ADMIN_PASSWORD='替换为实际密码'
# Publish the web console on all host interfaces. Use 127.0.0.1 for local access only.
WEB_HOST=0.0.0.0
WEB_PORT=8080
DATA_DIR=/srv/tibridge/data
```

在部署目录校验配置、拉取镜像并启动。`config -q` 只检查配置，不打印密码。

```sh
docker compose --env-file .env -f docker-compose.yaml config -q &&
  docker compose --env-file .env -f docker-compose.yaml pull &&
  docker compose --env-file .env -f docker-compose.yaml up -d
docker compose -f docker-compose.yaml ps
```

若容器反复重启，在同一目录执行 `docker compose -f docker-compose.yaml logs --tail=50 tibridge`，检查管理员密码和数据目录权限。

### 检查安装结果

两种方式都在部署主机上检查 Web 和 Engine。响应中的 `status` 和 `ticdc` 都应为 `ready`。

```sh
curl -fsS http://127.0.0.1:8080/api/ready
```

在部署主机打开 `http://127.0.0.1:8080`，用刚设置的账号登录。如果 Web 只监听本机，从工作电脑访问时可运行 `ssh -L 18080:127.0.0.1:8080 <用户>@<部署主机>`，保持会话打开，浏览器访问 `http://127.0.0.1:18080`。

### TiDB 目标库账号和权限

示例将 Oracle 的 `TBC1201E7A4.ORDERS` 写到 TiDB 的 `sales_mig.orders`。在 TiBridge 的目标连接里填写专用账号 `tibridge_writer`。这个账号要访问两个库：`sales_mig` 存业务数据，`tidb_cdc` 存检查点、全量进度和 Oracle 字典登记等任务状态。首次装载使用空目标表，应用在切换后再开始写入。

**建账号并授权检查点库。** 以下 SQL 由 TiDB DBA 执行。把 `192.0.2.10` 换成 TiDB 实际看到的 TiBridge 连接来源 IP，并替换密码。Docker 或 NAT 部署可能使用宿主机的出口 IP。已有专用账号时跳过 `CREATE USER`。

```sql
CREATE DATABASE IF NOT EXISTS `sales_mig`;
CREATE DATABASE IF NOT EXISTS `tidb_cdc`;
-- Use the client IP that TiDB sees for the migration host.
CREATE USER 'tibridge_writer'@'192.0.2.10' IDENTIFIED BY '<替换为实际强密码>';

-- The engine stores checkpoints and snapshot progress in this database.
GRANT CREATE, SELECT, INSERT, UPDATE, DELETE
ON `tidb_cdc`.* TO 'tibridge_writer'@'192.0.2.10';
```

即使 DBA 已建好业务表，也要保留检查点库的 `CREATE`：引擎会执行 `CREATE DATABASE IF NOT EXISTS` 和 `CREATE TABLE IF NOT EXISTS`，然后读写检查点及逐表复制进度。多个任务共用 `tidb_cdc` 时，上例授予的是整个状态库的权限。若要求任务之间隔离，CLI 可用 `--checkpoint-schema` 指定独立状态库，并将上述授权改到该库。

**业务库按建表方式二选一。**

- **使用已有表。** DBA 先建好空表，再逐表授权。下面的权限覆盖数据复制、核对和常规差异修复。新增迁移表时为新表再执行一次。

  ```sql
  -- Grant access to each pre-created target table.
  GRANT SELECT, INSERT, UPDATE, DELETE
  ON `sales_mig`.`orders` TO 'tibridge_writer'@'192.0.2.10';
  ```

- **TiCDC 自动建表。** 目标表可能尚不存在，按业务库授权。`CREATE` 用来建表，`ALTER` 用来补齐可转换的表属性，例如表注释和自增起点。若使用自定义建表 SQL，另按实际语句授权，例如单独执行 `CREATE INDEX` 时需要 `INDEX`。

  ```sql
  -- Use this grant when the migration task prepares the target tables.
  GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER
  ON `sales_mig`.* TO 'tibridge_writer'@'192.0.2.10';
  ```

**重新全量需单独授权。** Web 的“重新全量同步”会清空已有表，自动建表模式会删除后重建目标表。TiDB 执行 `TRUNCATE TABLE` 和 `DROP TABLE` 都需要 `DROP`。日常同步无需提前授予它。确定要重做全量时，由 DBA 核对任务涉及的表，按表临时授权，完成后收回。

**验证账号。** 从 TiBridge 部署环境用目标账号连接 TiDB，执行以下查询。`CURRENT_USER()` 显示实际匹配的账号和来源，`SHOW GRANTS` 应列出对应业务表（或业务库）和检查点库的授权。使用已有表时，再执行 `SHOW CREATE TABLE sales_mig.orders` 确认表名、列和主键，随后回到 Web 运行任务预检。

```sql
SELECT CURRENT_USER();
SHOW GRANTS;
```

### Oracle 采集账号

已有业务表可直接授权。按本文演练时，先连接 `FREEPDB1`，用测试 schema `TBC1201E7A4` 建表并写入一笔订单。非 CDB 直接连接业务库。

```sql
CREATE TABLE TBC1201E7A4.ORDERS (ID NUMBER(9) PRIMARY KEY, NOTE VARCHAR2(32));
INSERT INTO TBC1201E7A4.ORDERS (ID, NOTE) VALUES (1, 'baseline');
COMMIT;
```

DBA 在 SQL*Plus 中按 Oracle 部署方式选择一段执行。密码在提示符下输入。

**12c 及以上 CDB**。连接根服务，先用 `SHOW CON_NAME` 确认当前容器是 `CDB$ROOT`，业务 PDB 应处于 `READ WRITE`。下例在根容器创建公共账号，再切到业务 PDB 授予订单表的查询权限。

```sql
-- Connect to CDB$ROOT as a DBA before creating the common user.
SHOW CON_NAME
ACCEPT capture_pwd CHAR PROMPT 'Oracle capture password: ' HIDE
SET VERIFY OFF
CREATE USER C##TIBRIDGE IDENTIFIED BY "&capture_pwd" CONTAINER=ALL;
UNDEFINE capture_pwd
GRANT CREATE SESSION, SET CONTAINER TO C##TIBRIDGE CONTAINER=ALL;

-- Grant table access in the PDB that owns the source table.
ALTER SESSION SET CONTAINER = FREEPDB1;
GRANT SELECT ON TBC1201E7A4.ORDERS TO C##TIBRIDGE;
```

**11g 非 CDB**。直接在业务库建普通账号。12c 及以上非 CDB 的建号方法相同，运行日志 CDC 时还要授予 `LOGMINING`。

```sql
ACCEPT capture_pwd CHAR PROMPT 'Oracle capture password: ' HIDE
SET VERIFY OFF
CREATE USER TIBRIDGE IDENTIFIED BY "&capture_pwd";
UNDEFINE capture_pwd
GRANT CREATE SESSION TO TIBRIDGE;
GRANT SELECT ON TBC1201E7A4.ORDERS TO TIBRIDGE;
```

### 日志 CDC 所需权限



以 `FREEPDB1` 中的 `TBC1201E7A4` 为例：`FREEPDB1` 是 PDB，`TBC1201E7A4` 是存放业务表的 schema。若只迁 `TBC1201E7A4.ORDERS`，任务里只选这张表。在 `FREEPDB1` 中，DBA 给采集账号授予该表的 `SELECT` 和 `FLASHBACK`，并只对这张表开启全列补充日志。以后增加迁移表时，再逐表补齐。

LogMiner 读取 redo 所用的权限范围更大。TiBridge CE 当前的 CDB 授权脚本在 `CDB$ROOT` 向公共账号授予 `LOGMINING` 等权限，使用 `CONTAINER=ALL`。向导选表只限定任务复制哪些数据，不能据此保证账号只能读取 `TBC1201E7A4` 或 `FREEPDB1` 的 redo。如果 DBA 要求采集账号的日志访问严格限定在一个 PDB，当前项目的这套授权方式不满足该要求。Oracle 19c RU 10 起另有按 PDB 挖掘日志的机制，项目当前指南采用根容器采集。

#### 授权清单

仅全量任务需要登录、查询所选表及读取列和键目录的权限。CDB 还涉及容器切换。每增加一张表，都要给采集账号授予该表的 `SELECT`。

使用日志 CDC 并强制按 SCN 读取时，还需下列权限。CDB 的系统权限、SYS 包和视图权限在根容器授予公共账号，使用 `CONTAINER=ALL`。业务表权限在表所在的 PDB 授予。非 CDB 均在业务库执行。

| 用途 | 日志 CDC 授权项目 |
| --- | --- |
| 读取事务、运行 LogMiner | 授予 `SELECT ANY TRANSACTION` 和 `SYS.DBMS_LOGMNR` 的 `EXECUTE` 权限。12c 及以上另授 `LOGMINING`。 |
| 确定 SCN、redo 线程和打开的事务 | 分别对 `SYS.V_$DATABASE`、`SYS.GV_$DATABASE`、`SYS.V_$THREAD`、`SYS.GV_$TRANSACTION` 授 `SELECT`。 |
| 定位日志文件、读取 LogMiner 结果 | 分别对 `SYS.V_$ARCHIVED_LOG`、`SYS.V_$LOG`、`SYS.V_$LOGFILE`、`SYS.V_$LOGMNR_CONTENTS` 授 `SELECT`。 |
| 检查表级补充日志 | 对 `SYS.DBA_LOG_GROUPS` 授 `SELECT`。实际开通全列补充日志由 DBA 或表所有者执行。 |
| 固定 SCN 全量读取 | 对 `SYS.DBMS_FLASHBACK` 授 `EXECUTE`，对每张所选表再授 `FLASHBACK`，例如 `GRANT FLASHBACK ON TBC1201E7A4.ORDERS TO C##TIBRIDGE`。 |
| Web 自动列出 PDB（可选） | 如需使用“读取 PDB 列表”，对 `SYS.V_$PDBS` 授 `SELECT`。也可以直接填写已知 PDB 名。 |

在创建任务的第三步**对象与确认**中勾选源表，再展开 **Oracle 开启项与授权 SQL**，即可下载这些表的授权脚本。

![选择 Oracle 源表并展开授权 SQL](images/image-20261210092415675.png)

下载**权限检测与自动开通脚本**后，由 DBA 执行。

1. DBA 用默认设置 `c_apply = FALSE` 运行脚本。CDB 每次都从根服务运行，脚本会自行切到业务 PDB。
2. 检查 `MISSING` 后列出的 `GRANT`，逐条授权，或将相应段的 `c_apply` 改为 `TRUE` 后重跑。需要改动日志设置时，在维护窗口单独确认 `c_suplog`。
3. 将开关改回 `FALSE`，重跑脚本检查有无缺项。随后用采集账号重新连接，在 Web 执行任务预检。

Oracle 19c 的 LogMiner 文档还要求 `EXECUTE_CATALOG_ROLE`。使用 19c 时，请 DBA 一并核实。[Oracle 19c LogMiner 权限说明](https://docs.oracle.com/en/database/oracle/oracle-database/19/sutil/oracle-logminer-utility.html)

用采集账号连接业务 PDB 或非 CDB 业务服务，在同一个 SQL*Plus 会话中验证闪回权限。第二条查询应读到 `1, baseline`。

```sql
-- Run both queries in the same SQL*Plus session to test a fixed-SCN read.
COLUMN capture_scn NEW_VALUE captured_scn
SELECT TO_CHAR(SYS.DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER, 'FM99999999999999999999') AS capture_scn FROM dual;
SELECT id, note FROM TBC1201E7A4.ORDERS AS OF SCN &captured_scn WHERE id = 1;
```

### 检查数据库和表级日志

日志 CDC 需要保留足够的 UNDO，直到最后一张表读完初始快照。在线和归档 redo 要覆盖全量复制、增量积压及停机恢复所需的时段。

在根容器或非 CDB 业务库检查。实测配置使用 `ARCHIVELOG` 和 `FORCE_LOGGING=YES`，已启用库级最小补充日志。第二条查询列出的线程都应为 `OPEN`。

```sql
SELECT log_mode, force_logging, supplemental_log_data_min FROM v$database;
SELECT thread#, status FROM v$thread WHERE enabled <> 'DISABLED';
```

在业务表所在的库或 PDB 检查全列补充日志。对每张待迁表，都应查到 `ALL COLUMN LOGGING`。

```sql
SELECT owner, table_name, log_group_type
FROM dba_log_groups
WHERE owner = 'TBC1201E7A4' AND table_name = 'ORDERS';
```

若订单表缺少该项，可由 DBA 在维护窗口执行 `ALTER TABLE TBC1201E7A4.ORDERS ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS`，然后重新查询。

## 3. 创建同步任务

在 **连接管理** 登记 Oracle 和 TiDB 连接，再进入 **数据同步 → 同步任务 → 新建同步任务**。

**源端**选 Oracle。示例的根服务是 `FREE`，PDB 是 `FREEPDB1`，用户是 `C##TIBRIDGE`。如果 PDB 的监听服务名与 PDB 名称不同，在高级选项中填写 **PDB Service**。11g 非 CDB 只填实际服务名，PDB 和 PDB Service 留空。需要持续同步时选**日志 CDC**，一次性迁移选**全量同步**。

![Oracle 源端配置页，显示根服务、PDB、采集账号和日志 CDC 选项](images/oracle-log-source.zh.png)

**目标端**选 TiDB，填写 SQL 地址，常用端口为 `4000`。目标表尚未创建时选 **TiCDC 自动建表**。如果 DBA 已准备空表，选**使用已有表**。需要指定表定义时，在**预置目标库建表 SQL**中填写带库名的 TiDB 建表语句，列名和主键须与映射一致。

日志 CDC 任务在这一步展开**速度与恢复选项**，将 **Oracle 按 SCN 读取（闪回）**设为**强制开启（on）**。默认的自动模式在缺少闪回能力时可能改读当前值，初始全量一旦中断就需要重拷。

[![TiDB 目标配置与目标表准备方式](images/sync-img-2.png)](https://github.com/motease/tibridge-ce/blob/a0a13be127c109c985db1c7009fa7329cd543064/docs/images/sync-img-2.png)

在**对象与确认**中勾选 `FREEPDB1.TBC1201E7A4.ORDERS`（非 CDB 为 `TBC1201E7A4.ORDERS`），映射到 `sales_mig.orders`。本例的列映射为 `ID → id`、`NOTE → note`，主键为 `id`。点击**创建同步任务**，再手动**启动**。

先看预检结果，再到 TiDB 执行 `SHOW CREATE TABLE sales_mig.orders`，逐项核对主键、索引、默认值、自增属性和注释。如果任务报告跳过索引、约束或表达式，展开该表的 DDL 警告，确认应用是否依赖它。

## 4. 检查全量和增量数据

在任务详情查看**结构同步**和**全量复制**。已就绪和已复制的表数都应等于所选表数。如有失败，在下方对象列表中查看原因。全量默认 1 路读取，引擎支持时可选 2、4、8 路。提高并行数前先查看 Oracle 的读取负载。

[![任务详情中的结构、全量与增量进度及逐对象明细](images/sync-img-4.png)](https://github.com/motease/tibridge-ce/blob/a0a13be127c109c985db1c7009fa7329cd543064/docs/images/sync-img-4.png)

全量完成后，在 TiDB 执行 `SELECT note FROM sales_mig.orders WHERE id = 1`，应返回 `baseline`。仅全量任务到这里就可以做数据校验。日志 CDC 任务会继续读取 redo。

验证增量时，在 Oracle 演练表中选一个尚未使用的主键（下例为 `900001`）。每次提交后，等 TiDB 查到预期结果，再执行下一条。

| 在 Oracle 演练表执行 | 在 TiDB 执行及预期结果 |
| --- | --- |
| `INSERT INTO TBC1201E7A4.ORDERS (ID, NOTE) VALUES (900001, 'created'); COMMIT;` | `SELECT note FROM sales_mig.orders WHERE id = 900001;` 返回 `created`。 |
| `UPDATE TBC1201E7A4.ORDERS SET NOTE = 'updated' WHERE ID = 900001; COMMIT;` | 重复上条查询，返回 `updated`。 |
| `DELETE FROM TBC1201E7A4.ORDERS WHERE ID = 900001; COMMIT;` | 采用物理删除的映射时，重复查询返回零行。 |

要验证全量期间开启的事务或进程重启后的恢复，可使用项目提供的 Oracle Free 容器用例。[Oracle → TiDB 实库演练](https://github.com/motease/tibridge-ce/blob/a0a13be127c109c985db1c7009fa7329cd543064/engine/tests/ce/ordinary-tables/README.md#oracle--tidb)

## 5. 停写、核对和切换

*Cutover: Stop application writes on Oracle and keep replication running. Switch the application to TiDB after the last committed changes arrive and all selected tables pass comparison.*

1. 暂停 Oracle 上对迁移表的应用写入、定时作业和批处理，等在途事务全部提交或回滚。记录最后一批变更的主键和预期值。此时保持同步任务运行，应用暂不写 TiDB。
2. 在 TiDB 按主键核对最后一批新增、修改和删除。查看检查点和运行日志，确认没有积压或失败表。
3. 打开**数据校验**，选中全部待切换表，清除抽查时设置的过滤条件，再执行校验。发现差异时，先按主键核对列值，检查同步延迟、映射、时间精度和数值范围。确认以 Oracle 为准后再修复。修复沿用上次校验范围，完成后重新校验。
4. 全部一致后保存检查点和校验结果，停止同步任务，保持 Oracle 停写，再把应用连接切到 TiDB。验证关键查询、首笔写入和主键生成，随后恢复定时作业。如果校验未通过，继续使用 Oracle。若 TiDB 已有新的业务写入，回切前须先处理这部分数据。

[![选择校验表弹窗及本次校验的表清单](images/validation-img-2.png)](https://github.com/motease/tibridge-ce/blob/a0a13be127c109c985db1c7009fa7329cd543064/docs/images/validation-img-2.png)

## 常见问题

| 现象 | 处理 |
| --- | --- |
| 预检提示 LogMiner、Flashback 或表级日志缺失 | 核对账号、容器和表名。在对应容器运行授权检测脚本，补齐后重新预检。 |
| 快照过旧，或恢复时缺少归档 | 查清原 SCN 所需的 UNDO 或归档日志是否仍可用。缺少的归档可补回时，从原任务恢复。原快照或位点已不可用时，先确认目标数据如何处理，再安排重新全量。 |
| 服务重启或网络中断 | 保留 Web 元数据、任务目录、本地缓冲、表映射和 TiDB 检查点。连接恢复后打开原任务，执行**恢复**。“重新全量同步”会重建基线。 |
| 建表成功但列值有差异 | 按差异主键比较两端数据和目标列定义，重点查 `NUMBER` 的值域、时间精度和时区。改好映射后再修复、复检。 |
