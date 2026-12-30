# 使用 TiBridge CE 从 PostgreSQL 迁移到 TiDB

本文以订单库为例，把 PostgreSQL 数据库 `sales_pg` 中的 `"TBC1201E7A4".orders` 迁到 TiDB 的 `sales_mig.orders`。项目已在 PostgreSQL 16.16 和 TiDB 8.5.8 之间验证过普通表同步。[Engine 验证记录](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/COMPATIBILITY.md) · [Web 验证记录](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/web/COMPATIBILITY.md)

**迁移期间还要接单，选日志 CDC。** TiBridge CE 先复制快照中的订单，再把快照之后提交的新增、修改和删除写入 TiDB。等增量追平后，安排停写、核对和切换。下文按这种方式演练。

**只复制一次，选全量同步。** 采集账号能连接源库、读取所选表即可。任务通过普通 SQL 读取各表，复制完成后退出。如果订单和明细必须对应同一时点，应在复制前停写并等在途事务结束，核对通过后再恢复写入。以后改做日志 CDC，需重新建立全量基线。

## 迁移架构

![PostgreSQL 的内置插件 pgoutput 输出行变更，复制槽保留 WAL。TiBridge Engine 读取一致性快照并接续增量，写入 TiDB 订单表。](images/postgresql-to-tidb-architecture.zh.svg)

**PostgreSQL 源库。** 发布（publication）指定哪些表参与同步，逻辑复制槽为任务保留所需的预写日志（WAL）。`pgoutput` 是 PostgreSQL 内置的逻辑解码输出插件，无需单独安装。它把所选表的行变更编码成逻辑复制消息，供 Engine 读取。[PostgreSQL 逻辑复制协议](https://www.postgresql.org/docs/16/protocol-logical-replication.html)

**TiBridge Engine。** 全量期间，Engine 用同一份导出快照读取所选表，同时接收并暂存增量消息。全量完成的检查点写入 TiDB 后，Engine 从快照对应的日志位置（LSN）接续，按事务把已提交的变更写入 TiDB。[一致性快照](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/pkg/externalsource/postgreslogical/consistent_snapshot.go) · [增量暂存与回放](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/pkg/externalsource/postgreslogical/snapshot_wal.go)

例如，导出快照时订单金额为 100 元，全量复制期间客户又加购了 20 元。全量读到的是 100 元，等这笔更新在目标端提交后，TiDB 才会显示 120 元。验收时要核对最后一笔变更，仅看全量行数会漏掉这类更新。

## 1. 核对表结构

迁移已有表时，在 `psql` 中连接 `sales_pg`，执行 `\d+ "TBC1201E7A4".orders`，检查主键、列类型、默认值和索引。示例的 schema 名为大写，SQL 里要保留双引号。若建表时省略了引号，PostgreSQL 会将名称转为小写，请以源库实际名称为准。

| PostgreSQL 声明 | TiDB 自动建表结果 | 核对要点 |
| --- | --- | --- |
| `integer`、`bigint` | `INT`、`BIGINT` | 若使用 `serial` 或标识列，切换前核对序列进度和目标下一个订单号。 |
| `numeric(18,5)`、未指定精度的 `numeric` | `DECIMAL(18,5)`、`DECIMAL(65,30)` | 用最大金额和负数退款验证。后者最多容纳 35 位整数。 |
| `timestamp(6)`、`timestamptz(6)` | `DATETIME(6)` | 目标列不保存时区。选几笔跨时区订单，按同一业务时区回读核对。 |
| `boolean`、`bytea` | `TINYINT(1)`、`LONGBLOB` | 检查真假和 NULL，二进制值用十六进制比较。 |
| `uuid`、`jsonb` | `CHAR(36)`、`JSON` | 核对 UUID 文本和 JSON 字段值，检查依赖 PostgreSQL 运算符的查询。 |

优先选择有稳定主键的普通表，迁移期间暂停所选表的 DDL。另行盘点序列、视图、函数、触发器和应用里的 PostgreSQL 专用 SQL。范围类型、自定义类型和大对象先用真实数据试迁，分别验证建表、全量复制和更新。[PostgreSQL 列类型映射](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/pkg/externalsource/postgreslogical/schema.go)

### 准备演练表

已有业务表可跳过此步。首次演练时，请 DBA 先用 `CREATE DATABASE sales_pg;` 创建独立的测试库。再在 `psql` 中执行下面的脚本。订单号由应用提供，另外三列用于核对定点金额、可空备注和二进制数据。

```sql
\connect sales_pg
CREATE SCHEMA IF NOT EXISTS "TBC1201E7A4";
CREATE TABLE "TBC1201E7A4".orders (
    id      integer PRIMARY KEY,
    amount  numeric(18,5) NOT NULL,
    note    varchar(32),
    receipt bytea
);
COMMENT ON TABLE "TBC1201E7A4".orders IS '订单迁移演练表';
COMMENT ON COLUMN "TBC1201E7A4".orders.id IS '应用分配的唯一订单号';
COMMENT ON COLUMN "TBC1201E7A4".orders.amount IS '订单金额，单位为元';
COMMENT ON COLUMN "TBC1201E7A4".orders.note IS '订单备注，未填写时为空值';
COMMENT ON COLUMN "TBC1201E7A4".orders.receipt IS '电子回单的原始字节';

INSERT INTO "TBC1201E7A4".orders (id, amount, note, receipt)
VALUES (1, 100.00000, 'baseline', decode('00ff10', 'hex'));
```

## 2. 环境准备

在能访问 PostgreSQL 和 TiDB 的 Linux 主机上任选一种方式部署 TiBridge CE。示例使用 `v1.2.0` 和 SQLite 元数据库，PostgreSQL 监听 `5432`，TiDB SQL 服务监听 `4000`。使用 Docker 时，确认容器内也能解析并访问两个数据库地址。

### 方式一：使用 Linux 二进制包（bin）

准备与主机架构匹配的完整安装包及同名 `.sha256`。完整包解压后包含 `install.sh`、`tibridge.conf` 和 `ui/`。若下载的压缩包里只有三个可执行文件，可在目标架构的 Linux 构建机上进入项目根目录执行 `make package`，再从 `dist/` 取完整包。安装机需要 systemd、Python 3.6+ 和 root 权限。[Linux 打包和安装说明](../deploy/package/README.md)

```sh
# aarch64（arm64）主机请将下一行改为 pkg=tibridge-v1.2.0-linux-arm64.tar.gz
pkg=tibridge-v1.2.0-linux-amd64.tar.gz
sha256sum -c "$pkg.sha256" &&
  tar -xzf "$pkg" &&
  cd "${pkg%.tar.gz}"
```

编辑 `tibridge.conf`，填写 `INITIAL_ADMIN_USERNAME` 和 `INITIAL_ADMIN_PASSWORD`。密码至少 8 位，含大小写字母和数字，避开用户名。默认数据目录为 `/opt/tibridge-ce/data`。

```sh
chmod 600 tibridge.conf
sudo ./install.sh
systemctl status tibridge-ce.service --no-pager
```

### 方式二：使用 Docker Compose

在装有 Docker Engine 和 Compose 插件的 Linux 主机上创建部署目录，下载 v1.2.0 的 Compose 模板。

```sh
mkdir -p ~/tibridge-compose && cd ~/tibridge-compose
curl -fL -o docker-compose.yaml https://raw.githubusercontent.com/motease/tibridge-ce/8391be689a0d529c3ebca7a25afdbda83b5cc1ef/deploy/docker/docker-compose.yaml
touch .env && chmod 600 .env
```

在部署主机上运行 `uname -m`。下面的 `.env` 默认使用 x86_64（amd64）镜像。若结果为 `aarch64`（arm64），请注释第一条 `TIBRIDGE_IMAGE`，再取消第二条的注释。将管理员密码占位符替换为实际密码。

```dotenv
# x86_64 (amd64)
TIBRIDGE_IMAGE=registry.cn-hangzhou.aliyuncs.com/tibridge/tibridge-ce:v1.2.0
# aarch64 (arm64)
# TIBRIDGE_IMAGE=registry.cn-hangzhou.aliyuncs.com/tibridge/tibridge-ce:v1.2.0-arm64
INITIAL_ADMIN_USERNAME=admin
INITIAL_ADMIN_PASSWORD='替换为实际强密码'
WEB_HOST=127.0.0.1
WEB_PORT=8080
DATA_DIR=/srv/tibridge/data
```

容器默认以 root 运行，`DATA_DIR` 保存元数据库、任务文件和日志。若设置 `TIBRIDGE_USER`，请先授予对应 UID/GID 对该目录和已有文件的读写权限。

启动前，用 `docker compose config --images` 核对实际镜像地址。

```sh
docker compose config -q && docker compose pull && docker compose up -d
docker compose ps
```

### 检查安装结果

在部署主机执行 `curl -fsS http://127.0.0.1:8080/api/ready`。返回的 `status` 和 `ticdc` 都应为 `ready`。在本机浏览器打开 `http://127.0.0.1:8080` 登录。若从工作电脑访问，可先执行 `ssh -L 8080:127.0.0.1:8080 用户@部署主机`，再打开同一地址。

### TiDB 目标库账号和权限

由 TiDB DBA 创建业务库 `sales_mig`、检查点库 `tidb_cdc` 和专用写入账号。把示例 IP 换成 TiDB 实际看到的客户端地址。首次装载使用空目标表，应用在切换前保持对 TiDB 停写。

```sql
CREATE DATABASE IF NOT EXISTS sales_mig;
CREATE DATABASE IF NOT EXISTS tidb_cdc;
CREATE USER 'tibridge_writer'@'192.0.2.10' IDENTIFIED BY '<替换为实际强密码>';
-- Required even when the business tables already exist.
GRANT CREATE, SELECT, INSERT, UPDATE, DELETE
ON tidb_cdc.* TO 'tibridge_writer'@'192.0.2.10';
```

业务库授权按建表方式二选一。本例选择 **TiCDC 自动建表**，按业务库授予建表、调整表结构和读写权限。若提供自定义建表 SQL，按实际语句补充权限，例如单独创建索引需要 `INDEX`。

```sql
GRANT CREATE, ALTER, SELECT, INSERT, UPDATE, DELETE
ON sales_mig.* TO 'tibridge_writer'@'192.0.2.10';
```

如果选择 **使用已有表**，由 DBA 准备好空表，再逐表授予读写权限。`SELECT` 用于核对目标数据。

```sql
GRANT SELECT, INSERT, UPDATE, DELETE
ON sales_mig.orders TO 'tibridge_writer'@'192.0.2.10';
```

运行 `SHOW GRANTS FOR 'tibridge_writer'@'192.0.2.10';` 复核。常规同步无需 `DROP`。**重新全量同步** 会清空或重建目标表。确定要重做全量时，由 DBA 确认表清单后按表临时授予 `DROP`，完成后收回。保留 `tidb_cdc` 中的检查点和逐表全量进度。[Engine 检查点表实现](https://github.com/motease/tibridge-ce/blob/711cdaea13c028186aa88db34b0a3785a30f2701/engine/pkg/externalsource/checkpoint.go)

### PostgreSQL 采集账号

在 `psql` 中由 DBA 执行以下命令。`\password` 会提示输入密码。已有专用账号时跳过建号和设密，新增迁移表时逐表补授 `SELECT`。

```sql
\connect sales_pg
CREATE ROLE tibridge_capture LOGIN;
\password tibridge_capture
GRANT CONNECT ON DATABASE sales_pg TO tibridge_capture;
GRANT USAGE ON SCHEMA "TBC1201E7A4" TO tibridge_capture;
GRANT SELECT ON TABLE "TBC1201E7A4".orders TO tibridge_capture;
```

在 `pg_hba.conf` 中按实际出口 IP 放行 TiBridge。逻辑复制连接使用业务库名 `sales_pg`，`replication` 这个特殊值只匹配物理复制连接。检查规则顺序后，由 DBA 执行 `SELECT pg_reload_conf();` 重载配置。[PostgreSQL 连接认证规则](https://www.postgresql.org/docs/16/auth-pg-hba-conf.html)

```conf
host  sales_pg  tibridge_capture  192.0.2.10/32  scram-sha-256
```

从 TiBridge 部署主机验证连接。演练表应返回订单 `1` 和备注 `baseline`。

```sh
psql -h postgres.example -p 5432 -U tibridge_capture -d sales_pg \
  -c 'SELECT id, note FROM "TBC1201E7A4".orders ORDER BY id LIMIT 5;'
```

仅做全量同步时，验证通过后可直接[创建同步任务](#3-创建同步任务)，跳过逻辑复制和发布配置。

### 配置逻辑复制

**权限可以限定到哪个范围？** 业务表的 `SELECT` 可以逐表授权，发布只列本次迁移的表。`wal_level` 作用于整个 PostgreSQL 实例，`REPLICATION` 是角色属性，两者都不能只对一个 schema 生效。若要求账号只能连接 `sales_pg`，还需核对其他匹配的 HBA 规则和其他库通过 `PUBLIC` 继承的 `CONNECT` 权限。发布清单只决定本任务采集哪些表，不能用它限制复制账号的全部访问范围。[逻辑复制权限说明](https://www.postgresql.org/docs/16/logical-replication-security.html)

**检查主库参数。** 在源主库执行以下查询。示例使用 PostgreSQL 16，`is_standby` 应为 `false`，`wal_level` 应为 `logical`。

```sql
SELECT current_database(), pg_is_in_recovery() AS is_standby;
SHOW wal_level;
SHOW max_replication_slots;
SHOW max_wal_senders;
SHOW max_slot_wal_keep_size;
SELECT count(*) AS used_slots FROM pg_replication_slots;
SELECT count(*) AS used_senders FROM pg_stat_replication;
```

若需修改 `wal_level`，自建实例可由 DBA 执行 `ALTER SYSTEM SET wal_level = 'logical';`，托管实例按服务商要求调整。安排重启后再查一次。每个普通表采集进程持续使用一个专用逻辑槽，建立一致性快照时还会临时建槽、打开复制连接。计算余量时要计入已有主备复制和同时启动的其他任务。[逻辑复制参数](https://www.postgresql.org/docs/16/logical-replication-config.html) · [临时槽与快照导出](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/pkg/externalsource/postgreslogical/gate.go)

**授予复制权限并设置行身份。** 由 DBA 授予复制权限，表属主或 DBA 对每张迁移表设置 `REPLICA IDENTITY FULL`。TiBridge 需要更新或删除前的完整行值，有主键的表也要设置。

```sql
\connect sales_pg
ALTER ROLE tibridge_capture WITH REPLICATION;
ALTER TABLE "TBC1201E7A4".orders REPLICA IDENTITY FULL;

SELECT rolcanlogin, rolreplication FROM pg_roles
WHERE rolname = 'tibridge_capture';
SELECT relreplident, relrowsecurity FROM pg_class
WHERE oid = '"TBC1201E7A4".orders'::regclass;
```

本例的 `rolcanlogin`、`rolreplication` 都应为 `true`，`relreplident` 应为 `f`（FULL）。如果 `relrowsecurity` 为 `true`，还需用采集账号验证读取范围。Engine 的日志采集连接设置了 `row_security=off`，查询若会被行级安全策略过滤，PostgreSQL 会报错。可在该账号的独立会话里执行 `SET row_security = off;` 后重试读表，由 DBA 核实策略。[采集连接配置](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/pkg/externalsource/app/postgres.go)

### 从备库读取

本文日志 CDC 任务连接可写主库。若只做一次全量，可在允许查询的物理备库上试迁。主库停写并等事务结束后，用 `SELECT pg_current_wal_lsn();` 记录位点。再到同一复制链路的备库执行 `SELECT pg_last_wal_replay_lsn();`，等回放达到该位置再开始复制。

PostgreSQL 16 支持在热备上建立逻辑槽。采用这条路线时，表属性和发布要在主库配置，备库还要评估 `hot_standby_feedback`、物理复制槽和 WAL 保留条件。项目的兼容性记录未单列备库 CDC 验收，使用前需在相同拓扑演练建槽、全量接续增量和故障切换后的恢复。[PostgreSQL 16 备库逻辑解码](https://www.postgresql.org/docs/16/logicaldecoding-explanation.html)

## 3. 创建同步任务

### 连接源库和目标库

进入 **数据同步 → 同步任务 → 新建同步任务**。可使用 **连接管理** 中已保存的连接，或按下图手动填写。

**源端**选 **PostgreSQL → 日志 CDC**。地址填 `postgres.example:5432`，数据库填 `sales_pg`，账号填 `tibridge_capture`。展开 **高级选项**，本例将任务 ID 设为 `pg_sales_orders`，便于后面查找发布、复制槽和检查点。生产任务请用独立的 ID。只迁一次时，在本页选 **全量同步**。

![PostgreSQL 源库连接、日志 CDC 选项和高级选项中的任务 ID pg_sales_orders。](images/postgresql-log-source.zh.png)

**目标端**选 TiDB，填写 `tidb.example:4000`、`tibridge_writer` 和目标 Schema `sales_mig`。本例选 **TiCDC 自动建表**，结构恢复策略选 **停止并等待人工确认**。全量读取先用默认的 1 路，观察源库 I/O 和应用延迟后再调整。若 DBA 已建好空表，选 **使用已有表**。若要让任务执行指定的 TiDB 建表语句，选 **系统执行建表 SQL**，在下方填写带库名的建表语句。

![TiDB 目标端配置，目标 Schema 为 sales_mig，选择自动建表和停止并等待人工确认。](images/postgresql-tidb-target.zh.png)

### 选择订单表

在 **对象与确认** 中点击 **连接并加载对象**。勾选 `sales_pg.TBC1201E7A4.orders`，目标填 `sales_mig.orders`。Web 用“数据库.schema.表”显示源对象，连接 `sales_pg` 后执行的 SQL 只需写 `"TBC1201E7A4".orders`。示例以 `id` 为主键，保留默认键配置。

![订单表映射，源端为 sales_pg.TBC1201E7A4.orders，目标为 sales_mig.orders。](images/postgresql-table-mapping.zh.png)

### 为日志 CDC 任务创建发布（publication）

勾选表后展开 **PostgreSQL 开启项与授权 SQL**。在 **配置与最小授权 SQL** 中查找 `CREATE PUBLICATION`。向导把不同版本的写法放在注释里。复制脚本时，按实际版本取出相应的建发布语句，交给 DBA 或有数据库 `CREATE` 权限的表属主执行。已完成的建号和授权步骤可跳过。[向导生成授权 SQL 的实现](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/web/frontend/src/components/SyncPanel.vue)

![PostgreSQL 预检清单、当前任务对应的 CREATE PUBLICATION 示例及只读检查 SQL。](images/postgresql-cdc-grants.zh.png)

本例的任务 ID 是 `pg_sales_orders`，普通表进程名是 `pg_sales_orders_table`。Web 这条链路默认使用同名的发布和复制槽 `ticdc_pg_sales_orders_table`。任务 ID 不同时，以下查询中的名称也要跟着改。**发布由 DBA 预建，复制槽由 Engine 首次启动时创建。** 这样采集账号无需成为业务表的属主，也无需获得数据库 `CREATE` 权限。[Web 进程名](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/web/backend/internal/ticdc/runner.go) · [Engine 默认命名规则](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/pkg/externalsource/app/postgres.go)

以下为 PostgreSQL 16 的示例。先在源库查重。逻辑槽名称在整个 PostgreSQL 集群内唯一，如果新任务已经有同名槽，先查清归属，必要时换一个任务 ID。恢复已有任务时，保留原来的发布和复制槽。

```sql
\connect sales_pg
SELECT pubname FROM pg_publication
WHERE pubname = 'ticdc_pg_sales_orders_table';
SELECT slot_name, database, active FROM pg_replication_slots
WHERE slot_name = 'ticdc_pg_sales_orders_table';
```

新任务尚无同名发布时执行 `CREATE PUBLICATION`。恢复原任务时，只执行下方的 `SELECT` 复核发布内容。

```sql
CREATE PUBLICATION ticdc_pg_sales_orders_table
FOR TABLE "TBC1201E7A4".orders
WITH (publish_via_partition_root = true);

SELECT p.pubname, t.schemaname, t.tablename, t.attnames, t.rowfilter,
       p.pubinsert, p.pubupdate, p.pubdelete, p.pubtruncate, p.pubviaroot
FROM pg_publication AS p
JOIN pg_publication_tables AS t ON t.pubname = p.pubname
WHERE p.pubname = 'ticdc_pg_sales_orders_table';
```

确认查询返回 `TBC1201E7A4.orders`，`attnames` 包含全部四列，`rowfilter` 为空，增、改、删和 `TRUNCATE` 四个发布开关都为真。多表任务在同一个 `FOR TABLE` 后逐一列出所选表，保留全部行和列。TiBridge 会拒绝整库发布、按 schema 发布、行过滤和显式列清单。[Engine 对发布的检查](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/pkg/externalsource/postgreslogical/setup.go)

**迁移期间不要清空源表。** 发布中开启 `TRUNCATE` 是为了让 Engine 检测到清表操作。收到所选表的 `TRUNCATE` 消息后，Engine 会报错停止，TiDB 中的旧行仍然存在。此时需重新做全量同步。[Engine 对清表消息的处理](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/pkg/externalsource/postgreslogical/decode.go)

分区表要求 PostgreSQL 13 及以上版本。向导中选择分区根表，发布时指定根表并启用 `publish_via_partition_root`，父表和各分区都设置 `REPLICA IDENTITY FULL`。普通表使用 PostgreSQL 10 至 12 时，建发布语句省略 `WITH` 子句，检查系统视图时按当前版本选择可用列。

### 启动任务

点击 **创建同步任务**，进入任务详情后点击 **启动**。若预检失败，先核对当前连接的数据库、角色权限、行身份和发布名。修正后重新启动原任务。

## 4. 检查全量和增量数据

### 核对全量结果

在任务详情查看 **结构同步** 和 **全量复制**。本例只有一张订单表，两项进度都应达到 `1/1`。下图展示多表任务的通用进度页，结构已全部就绪，仍有表在全量复制中。

[![项目中的多表任务进度，显示结构、全量、增量和逐表明细。](images/sync-img-4.png)](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/docs/images/sync-img-4.png)

在 TiDB 查看表结构并回读第一笔订单。核对 `id` 主键和 `amount` 的小数位数，查询结果应为 `1、100.00000、baseline、00FF10`。仅全量任务可直接进入数据校验。

```sql
SHOW CREATE TABLE sales_mig.orders;
SELECT id, amount, note, HEX(receipt) AS receipt_hex
FROM sales_mig.orders WHERE id = 1;
```

### 验证新增、修改和删除

在 PostgreSQL 演练库中用有写权限的业务账号操作，先确认两端都没有订单 `900001`。下表每行单独提交，每次都在 TiDB 执行同一条查询，等结果符合预期再进行下一步。

```sql
SELECT amount, note, HEX(receipt) AS receipt_hex
FROM sales_mig.orders WHERE id = 900001;
```

| 在 PostgreSQL 的 `sales_pg` 执行 | TiDB 预期结果 |
| --- | --- |
| `INSERT INTO "TBC1201E7A4".orders (id, amount, note, receipt) VALUES (900001, 100.00000, 'created', decode('00ff10', 'hex'));` | 返回 `100.00000`、`created`、`00FF10`。 |
| `UPDATE "TBC1201E7A4".orders SET amount = 120.00000, note = NULL WHERE id = 900001;` | 金额为 `120.00000`，备注为 SQL `NULL`，回单仍是 `00FF10`。 |
| `DELETE FROM "TBC1201E7A4".orders WHERE id = 900001;` | 使用物理删除时返回零行。 |

### 检查复制槽和目标检查点

**在 PostgreSQL 主库查复制槽。** 以下查询只看本任务的专用槽。持续采集时，`plugin` 应为 `pgoutput`，`active` 通常为 `true`。暂停任务后，槽仍会保留 WAL。

```sql
SELECT slot_name, plugin, active, wal_status, restart_lsn, confirmed_flush_lsn,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS wal_distance
FROM pg_replication_slots
WHERE database = 'sales_pg' AND slot_name = 'ticdc_pg_sales_orders_table';
```

`restart_lsn` 是该槽可能仍需读取的最早 WAL 位置。`wal_distance` 可用来观察保留压力，不能直接换算成同步延迟。`confirmed_flush_lsn` 是消费端已向 PostgreSQL 确认的位置。全量期间它可能停在快照切点，先看全量进度和源库磁盘余量。[PostgreSQL 复制槽字段](https://www.postgresql.org/docs/16/view-pg-replication-slots.html) · [Engine 全量期间的进度反馈](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/pkg/externalsource/postgreslogical/snapshot_wal.go)

**在 TiDB 查检查点。** 用普通表进程名查 `applier_name`。`position_offset` 以整数存储，下面的 `applied_lsn` 将增量位点转成 PostgreSQL 常用的十六进制格式，方便对照。

```sql
SELECT applier_name, position_file, position_offset, updated_at,
       CASE WHEN position_file = 'lsn' THEN
           CONCAT(HEX(position_offset DIV 4294967296), '/',
                  HEX(MOD(position_offset, 4294967296)))
       END AS applied_lsn
FROM tidb_cdc.external_source_checkpoint
WHERE applier_name = 'pg_sales_orders_table';
```

| `position_file` | 怎么判断 |
| --- | --- |
| `snapshot` | 任务已记录初始位置。结合日志检查快照是否开始建立。 |
| `snapshot-consistent` | 正在读取一致性快照，或上次读取在完成前中断。此时还没有可用来接续增量的完整基线。 |
| `lsn` | 全量完成标记已经持久化，任务可从该位置接续增量。切换前仍需回读最后一批订单。 |

增量空闲时，Engine 也可能根据心跳推进检查点。判断某笔更新是否已经写入 TiDB，要看这笔订单的实际值。[位点与复制槽校验](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/pkg/externalsource/postgreslogical/source.go) · [项目实库演练](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/tests/ce/ordinary-tables/README.md)

## 5. 停写、核对和切换

1. 暂停向 PostgreSQL 迁移表写入的应用、定时作业和批处理，等在途事务提交或回滚。记录最后几笔订单的主键和预期结果，日志 CDC 任务继续运行。
2. 在 TiDB 核对最后一批新增、修改和删除，查看任务日志及检查点，确认没有失败表和未处理的积压。
3. 打开 **数据校验**，选中全部待切换表，清除抽查用的过滤条件后执行核对。发现差异时，先按主键检查列值、映射和同步进度。确认以 PostgreSQL 为准后再修复，修复完成后重新核对全部待切换表。
4. 校验通过后保存结果和检查点，停止同步任务，保持 PostgreSQL 停写。业务用序列或标识列发号时，核对源端已分配的号码和 TiDB 下一可用值。将应用切到 TiDB，验证关键查询、首笔写入和新订单号，再恢复作业。
5. 若校验未通过，可在 PostgreSQL 恢复业务。若 TiDB 已经有新写入，回切前先处理这部分数据。回退窗口结束后，DBA 核实任务归属，清理确定不再使用的专用槽和发布，回收迁移账号的额外权限。

[![数据校验通用界面，选择本次要核对的表。](images/validation-img-2.png)](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/docs/images/validation-img-2.png)

## 常见问题

**任务中断后可以直接恢复吗？** 先看第 4 节查到的 `position_file`，再判断源库是否还保留所需 WAL。

- **增量阶段断线。** 若检查点为 `lsn`，原槽、发布和任务目录都还在，且所需 WAL 可读，连接恢复后可在原任务执行 **恢复**。
- **初始全量中断。** 如果检查点停在 `snapshot-consistent`，日志提示 `interrupted PostgreSQL exported snapshot cannot be restored`，原导出快照已经失效。当前 PostgreSQL → TiDB 链路需要重新建立全量基线。先确认目标表允许清空，或换用新的空目标表。重做全量时要一起处理原目标数据和检查点。[快照恢复条件](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/pkg/externalsource/app/postgres_snapshot_recovery.go)
- **复制槽丢失或 `wal_status = 'lost'`。** 新建同名槽无法补回中间缺失的变更。若引擎提示槽已确认的位置超过检查点，先查是否有其他消费者推进或重建过槽。无法从原位点续读时，按重新全量处理。

| 其他现象 | 检查和处理 |
| --- | --- |
| 能登录，找不到订单表 | 确认数据库是 `sales_pg`，schema 大小写与源库一致，账号具有 schema 的 `USAGE` 和表的 `SELECT`。 |
| 启动时报 publication 不存在或没有建发布权限 | 复核任务 ID 与页面生成的发布名。由 DBA 在 `sales_pg` 中按本次表清单创建发布。向导里的 `CREATE PUBLICATION` 示例默认带注释。 |
| 预检提示行身份不符 | 检查 `relreplident` 是否为 `f`。分区表还要逐个检查分区，映射时选根表。 |
| 金额或时间有差异 | 按主键取出两端的原始值，核对金额精度、小数位数和两端会话时区，再检查应用如何读取这些列。 |
| 快照建立慢或报复制槽不足 | 查长事务、可用槽和 WAL sender 数。快照导出需要临时槽，检查同时启动的任务数。 |
| 源库 WAL 持续增长 | 按槽检查 `active`、`restart_lsn` 和剩余磁盘。确认任务是否暂停、全量是否还在推进、目标写入是否受阻。先查明槽归属再决定是否清理。 |
