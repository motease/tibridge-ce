# 使用 TiBridge CE 从 PostgreSQL 迁移到 TiDB

本文把 PostgreSQL 数据库 `sales_pg` 中的订单表 `"TBC1201E7A4".orders` 迁到 TiDB 的 `sales_mig.orders`。订单在迁移期间还会产生，因此示例使用 **日志 CDC**。TiBridge CE 先按同一个 PostgreSQL 快照复制所选表，再从对应的 WAL 日志位置（LSN）接续已提交的增删改。项目已有 PostgreSQL 16.16 → TiDB 8.5.8 的 Engine 和 Web 验证记录。[Engine 兼容性记录](https://github.com/motease/tibridge-ce/blob/711cdaea13c028186aa88db34b0a3785a30f2701/engine/COMPATIBILITY.md) · [Web 兼容性记录](https://github.com/motease/tibridge-ce/blob/711cdaea13c028186aa88db34b0a3785a30f2701/web/COMPATIBILITY.md)

如果只搬一次，且允许在复制和核对期间停写，可以选 **全量同步**。它用普通 SQL 读取各表，复制完成后退出。多张表需要对齐到同一业务时点时，先停写并等在途事务结束。仅全量任务不会为以后的日志 CDC 建立起始位点。

## 迁移架构

![全量时 Engine 读取导出快照。增量时 PostgreSQL 源库的内置插件 pgoutput 输出行变更，TiBridge Engine 接收变更并写入 TiDB。](images/postgresql-to-tidb-architecture.zh.svg)

**PostgreSQL 源库。** `pgoutput` 是 PostgreSQL 内置的逻辑解码输出插件，无需单独安装。逻辑复制槽保留采集所需的 WAL，publication 指定要发布的表。订单发生增删改时，`pgoutput` 将对应的行变更编码为逻辑复制消息，供 Engine 读取。[PostgreSQL 逻辑复制协议](https://www.postgresql.org/docs/16/protocol-logical-replication.html)

**TiBridge Engine。** 全量期间，Engine 按同一个导出快照读取所选表，同时接收源库发来的增量变更。全量进度持久化后，Engine 从快照对应的 LSN 接续，把已提交的增删改写入 TiDB 的 `sales_mig.orders`。任务中断后要从原位点恢复，需保留源端复制槽、部署主机的任务目录和 TiDB 检查点。[一致性快照实现](https://github.com/motease/tibridge-ce/blob/711cdaea13c028186aa88db34b0a3785a30f2701/engine/pkg/externalsource/postgreslogical/consistent_snapshot.go)

## 1. 核对表结构

在 `psql` 中连接 `sales_pg`，执行 `\d+ "TBC1201E7A4".orders`，确认订单表主键、列类型、默认值和索引。示例约定 `id` 是 `integer` 主键，`note` 是 `varchar(32)`。PostgreSQL 会把不加引号的标识符转成小写，所以文中大写的 schema 名在 SQL 里都带双引号。已有库用小写建了 schema 时，以目录中查到的实际名称为准。

| PostgreSQL 列 | TiDB 自动建表的列类型 | 试迁时检查 |
| --- | --- | --- |
| `integer`、`bigint` | `INT`、`BIGINT` | 按最大主键回读，再确认切换后的应用怎样分配新订单号。 |
| `numeric(18,5)`、无精度声明的 `numeric` | `DECIMAL(18,5)`、`DECIMAL(65,30)` | 用真实金额的最大值、负数和小数测试。后者最多容纳 35 位整数。 |
| `timestamp(6)`、`timestamptz(6)` | `DATETIME(6)` | 目标列没有时区信息。对带时区的时间约定业务时区，按同一时区回读核对。 |
| `boolean`、`bytea` | `TINYINT(1)`、`LONGBLOB` | 检查真假和 NULL，二进制列按字节长度和内容核对。 |

普通表优先选有稳定主键的表。序列、函数、视图、触发器以及应用里的 PostgreSQL 专用 SQL 要另行盘点。迁移期间暂停所选表的 DDL。业务使用范围类型、自定义类型或大对象时，先用真实列值验证建表、全量和增量更新，再决定如何映射。[PostgreSQL 列类型映射](https://github.com/motease/tibridge-ce/blob/711cdaea13c028186aa88db34b0a3785a30f2701/engine/pkg/externalsource/postgreslogical/schema.go)

## 2. 环境准备

在能连接 PostgreSQL 和 TiDB SQL 端口的 Linux 主机上任选一种方式安装。以下用 TiBridge CE `v1.1.0`、SQLite 元数据库和本机 `8080` 端口。使用容器时，数据库地址须能从容器内访问。

### 方式一：使用 Linux 二进制包（bin）

准备与主机架构匹配的完整安装包及同名 `.sha256`。完整包解压后包含 `install.sh`、`tibridge.conf` 和 `ui/`。若只有三个可执行文件，可在目标架构的 Linux 构建机上进入项目根目录执行 `make package`，再从 `dist/` 取完整包。安装机需要 systemd、Python 3.6+ 和 root 权限。[Linux 打包和安装说明](https://github.com/motease/tibridge-ce/blob/711cdaea13c028186aa88db34b0a3785a30f2701/deploy/package/README.md)

```sh
# Use linux-arm64 on an ARM host.
pkg=tibridge-v1.1.0-linux-amd64.tar.gz
sha256sum -c "$pkg.sha256" && tar -xzf "$pkg" && cd "${pkg%.tar.gz}"
```

编辑 `tibridge.conf`，填写 `INITIAL_ADMIN_USERNAME` 和 `INITIAL_ADMIN_PASSWORD`。密码至少 8 位，含大小写字母和数字，避开用户名。默认数据目录为 `/opt/tibridge-ce/data`。

```sh
chmod 600 tibridge.conf
sudo ./install.sh
systemctl status tibridge-ce.service --no-pager
```

### 方式二：使用 Docker Compose

在已安装 Docker Engine 和 Compose 插件的主机执行以下命令，下载与示例相配的 Compose 文件。[项目 Compose 模板](https://github.com/motease/tibridge-ce/blob/711cdaea13c028186aa88db34b0a3785a30f2701/deploy/docker/docker-compose.yaml)

```sh
mkdir -p ~/tibridge-compose && cd ~/tibridge-compose
curl -fL -o docker-compose.yaml https://raw.githubusercontent.com/motease/tibridge-ce/711cdaea13c028186aa88db34b0a3785a30f2701/deploy/docker/docker-compose.yaml
touch .env && chmod 600 .env
```

把以下内容写入 `.env` 并替换密码。arm64 主机把镜像标签改成 `v1.1.0-arm64`。容器默认以 root 运行，`DATA_DIR` 保存元数据库、任务文件和日志。若设置 `TIBRIDGE_USER`，请先将该目录的读写权限交给对应 UID/GID。

```dotenv
TIBRIDGE_IMAGE=registry.cn-hangzhou.aliyuncs.com/tibridge/tibridge-ce:v1.1.0
INITIAL_ADMIN_USERNAME=admin
INITIAL_ADMIN_PASSWORD='替换为实际强密码'
WEB_HOST=127.0.0.1
WEB_PORT=8080
DATA_DIR=/srv/tibridge/data
```

```sh
docker compose config -q && docker compose pull && docker compose up -d
docker compose ps
```

### 检查安装结果

在部署主机执行 `curl -fsS http://127.0.0.1:8080/api/ready`。返回的 `status` 和 `ticdc` 都应为 `ready`。在本机浏览器打开 `http://127.0.0.1:8080` 登录。若从工作电脑访问，可先执行 `ssh -L 8080:127.0.0.1:8080 用户@部署主机`，再打开同一地址。

### PostgreSQL 源库账号和日志设置

**先授权读表。** DBA 在 `psql` 中连接源数据库执行以下命令。按表授予 `SELECT`，每增加一张迁移表就补一条。已有专用账号可跳过创建和设密。

```sql
\connect sales_pg
CREATE ROLE tibridge_capture LOGIN;
\password tibridge_capture
GRANT CONNECT ON DATABASE sales_pg TO tibridge_capture;
GRANT USAGE ON SCHEMA "TBC1201E7A4" TO tibridge_capture;
GRANT SELECT ON TABLE "TBC1201E7A4".orders TO tibridge_capture;
```

在 `pg_hba.conf` 放行 TiBridge 的实际出口地址，例如 `host sales_pg tibridge_capture 192.0.2.10/32 scram-sha-256`，检查规则顺序后重载。逻辑复制连接指定业务库名 `sales_pg`。如果要求账号只能连接这个库，还要检查其他匹配的 HBA 规则及其他库通过 `PUBLIC` 继承的 `CONNECT` 权限。

可从部署主机用采集账号验证实际读取权限。若启用了行级安全策略（RLS），用该账号与表属主分别查询几笔应迁订单，核对可见范围。仅做全量同步时可跳到「TiDB 目标库账号和权限」。

```sh
psql -h postgres.example -p 5432 -U tibridge_capture -d sales_pg \
  -c 'SELECT id, note FROM "TBC1201E7A4".orders ORDER BY id LIMIT 5;'
```

**持续同步再开逻辑复制。** `wal_level` 是实例参数，`REPLICATION` 是角色属性；两者都不能按 schema 单独授予。每个逻辑槽只属于一个数据库，每个任务用自己的 publication 明确列出所选表。publication 限定任务的采集范围，本身不能充当复制账号的访问控制边界。[PostgreSQL 复制安全说明](https://www.postgresql.org/docs/16/logical-replication-security.html)

```sql
SHOW wal_level;
SHOW max_replication_slots;
SHOW max_wal_senders;
SELECT count(*) AS used_slots FROM pg_replication_slots;
SELECT count(*) AS used_senders FROM pg_stat_replication;

-- Run as a DBA, only for continuous replication.
ALTER ROLE tibridge_capture WITH REPLICATION;
-- Run as the table owner or DBA.
ALTER TABLE "TBC1201E7A4".orders REPLICA IDENTITY FULL;
```

若 `wal_level` 不是 `logical`，由 DBA 在自建实例执行 `ALTER SYSTEM SET wal_level = 'logical';`，或在托管实例修改相应参数。安排重启后，再执行 `SHOW wal_level;` 确认生效。复制槽和 WAL sender 要给现有副本、其他任务和本次采集留足容量。除了持续使用的专用槽，Engine 在建立一致快照时还会短暂使用额外的槽和复制连接。有主键的表也要设置 `REPLICA IDENTITY FULL`，以便任务读取更新和删除前的行值。[逻辑复制参数](https://www.postgresql.org/docs/16/logical-replication-config.html) · [Engine 导出快照的实现](https://github.com/motease/tibridge-ce/blob/711cdaea13c028186aa88db34b0a3785a30f2701/engine/pkg/externalsource/postgreslogical/gate.go)

**由 DBA 或表属主预建 publication。** 在第 3 节的向导中填写任务、勾选源表，再展开 **PostgreSQL 开启项与授权 SQL**，取得本任务使用的 publication 名。下例在 `sales_pg` 的 `psql` 会话中执行，提示时粘贴该名称。这样采集账号只需读表和复制权限，建 publication 的操作者需有该库的 `CREATE` 权限和所选表的所有权，或由 DBA 执行。[向导生成授权 SQL 的实现](https://github.com/motease/tibridge-ce/blob/711cdaea13c028186aa88db34b0a3785a30f2701/web/frontend/src/components/SyncPanel.vue)

```sql
\prompt 'Publication name from TiBridge: ' pubname
CREATE PUBLICATION :"pubname" FOR TABLE "TBC1201E7A4".orders;
SELECT pubname, schemaname, tablename
FROM pg_publication_tables WHERE pubname = :'pubname';
```

多表任务在同一个 `FOR TABLE` 里列出全部所选表，保留默认发布操作，不加行过滤或列清单。分区表要求 PostgreSQL 13+，需在父表和每个子分区上设置 `REPLICA IDENTITY FULL`，建 publication 时列父表并加 `WITH (publish_via_partition_root = true)`。任务专用的逻辑复制槽由 Engine 管理。[Engine 对 publication 和表的检查](https://github.com/motease/tibridge-ce/blob/711cdaea13c028186aa88db34b0a3785a30f2701/engine/pkg/externalsource/postgreslogical/setup.go)

**从备库读取。** 本文的日志 CDC 步骤使用可写主库。只有一次性复制需求时，可先在可查询的物理备库试跑全量任务，并在核对前确认备库已回放到计划的业务时点。PostgreSQL 16 支持在热备上建立逻辑槽，但需要主库配置、备库反馈和 WAL 保留配合，且 publication 和表属性的变更须在主库执行。项目上述兼容性记录未单列备库 CDC 验收。采用这条路线前，应在同版本拓扑演练建槽、全量接续增量和主备切换后的恢复。[PostgreSQL 16 备库逻辑解码说明](https://www.postgresql.org/docs/16/logicaldecoding-explanation.html)

### TiDB 目标库账号和权限

DBA 创建业务库 `sales_mig`、检查点库 `tidb_cdc` 和写入账号。把示例 IP 换成 TiDB 实际看到的客户端地址。首次装载使用空目标表，应用在切换前保持对 TiDB 停写。

```sql
CREATE DATABASE IF NOT EXISTS sales_mig;
CREATE DATABASE IF NOT EXISTS tidb_cdc;
CREATE USER 'tibridge_writer'@'192.0.2.10' IDENTIFIED BY '<替换为实际强密码>';
-- Required even when the business tables already exist.
GRANT CREATE, SELECT, INSERT, UPDATE, DELETE
ON tidb_cdc.* TO 'tibridge_writer'@'192.0.2.10';
```

业务库授权按建表方式二选一。**使用已有表**时，由 DBA 准备空表并逐表授予读写权限；`SELECT` 用于读取目标数据做核对。

```sql
GRANT SELECT, INSERT, UPDATE, DELETE
ON sales_mig.orders TO 'tibridge_writer'@'192.0.2.10';
```

选择 **TiCDC 自动建表** 时，按业务库授予建表、调整表结构和读写权限。若提供自定义建表 SQL，按实际语句补充权限，例如单独创建索引需要 `INDEX`。

```sql
GRANT CREATE, ALTER, SELECT, INSERT, UPDATE, DELETE
ON sales_mig.* TO 'tibridge_writer'@'192.0.2.10';
```

运行 `SHOW GRANTS FOR 'tibridge_writer'@'192.0.2.10';` 复核。常规同步无需 `DROP`。若以后明确要执行 **重新全量同步**，该操作会清空或重建目标表，由 DBA 确认表清单后按表临时授予 `DROP`，完成后收回。保留 `tidb_cdc` 中的检查点和逐表全量进度。[Engine 检查点表实现](https://github.com/motease/tibridge-ce/blob/711cdaea13c028186aa88db34b0a3785a30f2701/engine/pkg/externalsource/checkpoint.go)

## 3. 创建同步任务

1. 打开 **数据同步 → 同步任务 → 新建同步任务**。源端选 **PostgreSQL → 日志 CDC**，可使用已登记的连接，也可填写地址 `postgres.example:5432`、数据库 `sales_pg`、账号 `tibridge_capture` 和密码。「数据库」填库名，schema 在选择表时指定。
2. 目标端选 **TiDB**，填写 TiDB SQL 地址（通常为 `4000` 端口）和 `tibridge_writer`。根据第 2 节的授权选择 **使用已有表** 或 **TiCDC 自动建表**。
3. 在 **对象与确认** 展开 schema `TBC1201E7A4`，勾选 `orders`，目标库填 `sales_mig`，目标表填 `orders`。核对主键 `id` 和列映射。请 DBA 按此页生成的名称和表清单准备 publication。
4. 点击 **创建同步任务**，回到任务详情后 **启动**。若预检失败，按提示修正当前任务的权限、表属性或 publication，再启动原任务。

![TiBridge CE 源端配置实图，已选择 PostgreSQL 和日志 CDC，数据库为 sales_pg。](images/postgresql-log-source.zh.png)

## 4. 检查全量和增量数据

在任务详情查看 **结构同步** 和 **全量复制**。所选表应全部就绪且复制完成；失败原因可在逐表明细里查看。在 TiDB 运行 `SHOW CREATE TABLE sales_mig.orders;`，确认主键、金额和时间列的定义。再选几笔迁移前已存在的订单，分别从两端按 `id` 回读。

[![任务详情通用界面，显示结构、全量、增量和逐表进度。](images/sync-img-4.png)](https://github.com/motease/tibridge-ce/blob/711cdaea13c028186aa88db34b0a3785a30f2701/docs/images/sync-img-4.png)

在演练库中，用有写权限的业务账号挑一个两端都不存在的主键。以下以 `900001` 为例。每行作为独立事务提交，在 TiDB 查到该行的预期结果后再执行下一行。示例使用物理删除，假定其他业务列允许使用默认值或 NULL。

| 在 PostgreSQL 的 `sales_pg` 中执行 | 在 TiDB 执行 `SELECT note FROM sales_mig.orders WHERE id = 900001;` |
| --- | --- |
| `INSERT INTO "TBC1201E7A4".orders (id, note) VALUES (900001, 'created');` | 返回 `created`。 |
| `UPDATE "TBC1201E7A4".orders SET note = 'updated' WHERE id = 900001;` | 返回 `updated`。 |
| `DELETE FROM "TBC1201E7A4".orders WHERE id = 900001;` | 返回零行。 |

DBA 可在源主库检查复制槽。下面查询列出 `sales_pg` 的逻辑槽，按任务槽名查看。持续运行时关注 `restart_lsn` 到当前 WAL 末尾的距离和磁盘余量。这个距离反映源库因槽而需要保留的 WAL，判断某笔订单是否已到 TiDB 仍应按主键查询。[项目实库演练及 WAL 丢失用例](https://github.com/motease/tibridge-ce/blob/711cdaea13c028186aa88db34b0a3785a30f2701/engine/tests/ce/ordinary-tables/README.md)

```sql
SELECT slot_name, active, wal_status, restart_lsn, confirmed_flush_lsn,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal
FROM pg_replication_slots
WHERE slot_type = 'logical' AND database = 'sales_pg';
```

## 5. 停写、核对和切换

1. 暂停写 PostgreSQL 迁移表的应用、定时作业和批处理，等待在途事务提交或回滚。记录最后几笔订单的主键及变更，保持 CDC 任务运行。
2. 在 TiDB 回读最后一批插入、更新和删除，查看任务检查点和异常日志。全量行数一致不足以证明末尾的更新和删除都已到达。
3. 在 **数据校验** 中选中全部待切换表，清除试迁时的过滤条件，执行核对。发现差异，先按主键查看列值、映射和日志。确认以 PostgreSQL 为准后再修复，并重新对全部待切换表执行校验。
4. 校验通过后保存结果和最后检查点，停止任务，保持 PostgreSQL 停写。将应用切到 TiDB，验证关键查询、第一笔新增订单以及新主键的生成，然后恢复作业。若 TiDB 已接收新写入，回切前须处理这部分数据。
5. 回退窗口结束且确认不再从原位点恢复后，由 DBA 核对槽名和任务归属，清理不再使用的专用槽和 publication。停用的槽仍可能保留 WAL。

[![数据校验通用界面，选择本次要核对的表。](images/validation-img-2.png)](https://github.com/motease/tibridge-ce/blob/711cdaea13c028186aa88db34b0a3785a30f2701/docs/images/validation-img-2.png)

## 常见问题

| 现象 | 检查和处理 |
| --- | --- |
| 能登录，找不到订单表 | 检查连接是否为 `sales_pg`、schema 大小写是否正确，以及账号是否有 schema 的 `USAGE` 和表的 `SELECT`。 |
| 预检提示行身份或 publication 不匹配 | 用向导生成的名称查询 `pg_publication_tables`。核对成员表、完整行身份、发布操作以及分区根表设置。 |
| 快照启动慢或报复制槽不足 | 检查长事务、可用槽和 WAL sender 数。临时导出快照也需要余量。先确认槽的归属，保留其他消费者在用的槽。 |
| 网络中断，或恢复时提示所需 WAL 已丢失 | 保留任务目录和检查点，连接恢复后从原任务恢复。若原槽已经丢失或 `wal_status = 'lost'`，新建同名槽不能补回中间变更。确认目标表可清空或准备新的空目标后，重新做全量并核对。 |
| 金额或时间有差异 | 按差异主键核对两端列定义、数值范围、精度和会话时区，再决定是调整目标列、应用读取方式还是修复数据。 |
