# 使用 TiBridge CE 从 SQL Server 迁移到 TiDB

本文以订单库为例，把 SQL Server 数据库 `sales_sql` 中的 `[TBC1201E7A4].[orders]` 迁到 TiDB 的 `sales_mig.orders`。TiBridge CE 的 Engine 和 Web 已在 SQL Server 2022 Developer（`16.0.4255.1`）与 TiDB 8.5.8 之间验证过普通表同步。[Engine 验证记录](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/COMPATIBILITY.md) · [Web 验证记录](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/web/COMPATIBILITY.md)

**迁移期间还要接单，选日志 CDC。** TiBridge 先复制已有订单，再把复制期间和后续提交的新增、修改、删除写入 TiDB。应用可以继续写 SQL Server，等到切换前再停写核对。

**只搬一次，选全量同步。** 采集账号只需能连接源库并读取所选表。任务用普通 SQL 复制数据，完成后退出。若订单表和明细表必须对应同一时点，先停写，等在途事务结束后再复制，直到核对完成。以后改做日志 CDC，需重新建立全量基线。

## 迁移架构

![SQL Server Agent 调度捕获作业写入 CDC 变更表。TiBridge Engine 先复制订单表，再按提交 LSN 读取变更并写入 TiDB。](images/sqlserver-to-tidb-architecture.zh.svg)

在 SQL Server 上，**变更数据捕获（CDC）** 负责从事务日志提取行变更。本例由 SQL Server Agent 调度捕获作业，把变更和事务提交时的日志序列号（LSN）写入 CDC 变更表。TiBridge Engine 通过 SQL 连接读取业务表和变更表。

任务启动时，Engine 先根据 CDC 已捕获的最大 LSN 和各表捕获实例的有效起点确定起始 LSN，再按主键分块复制订单。各批数据的读取时间可能不同。例如，某笔订单在扫描前刚改过金额，全量读到的可能已经是新值。全量结束后，Engine 仍会从起始 LSN 之后按提交顺序回放变更，按键处理两次读到的同一笔订单。因此，**全量完成后还要等增量追平，才能做最终核对**。[起始 LSN 的确定](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/pkg/externalsource/mssqlcdc/setup.go) · [分块复制](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/pkg/externalsource/mssqlcdc/snapshot.go) · [增量读取](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/pkg/externalsource/mssqlcdc/stream.go)

## 1. 核对表结构

优先选择有主键或稳定、非空唯一键的普通表。迁移期间暂停所选表的 DDL。盘点应用依赖的存储过程、触发器、视图、SQL Server Agent 业务作业和 T-SQL 查询，分别安排改造和验证。

下表列出常用字段的自动建表结果。试迁时，用业务数据分别检查全量值和更新后的值。[SQL Server 类型映射](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/pkg/externalsource/mssqlcdc/schema.go)

| SQL Server 声明 | TiDB 建表结果 | 核对要点 |
| --- | --- | --- |
| `int`、`bigint` | `INT`、`BIGINT` | 源表用了 `IDENTITY` 时，核对目标自增属性和接管后的下一个订单号。 |
| `decimal(18,2)`、`money` | `DECIMAL(18,2)`、`DECIMAL(19,4)` | 按订单号核对金额、折扣和负数退款。 |
| `nvarchar(191)`、`nvarchar(max)` | `VARCHAR(191)`、`LONGTEXT` | 检查中文、空串、NULL，以及排序规则对唯一键的影响。 |
| `datetime2(7)`、`datetimeoffset(7)` | `DATETIME(6)` | 最多保留微秒。带偏移的时间按目标会话时区转换，目标列不保存原偏移。 |
| `uniqueidentifier`、`varbinary(max)` | `CHAR(36)`、`LONGBLOB` | 比较 GUID 文本及二进制内容、长度。 |
| `rowversion`（`timestamp`） | `BINARY(8)` | 这是行版本号。若应用靠它做乐观锁，切换前要验证 TiDB 端更新版本号的逻辑。 |

**准备演练表。** 已有业务表可跳过此步。在独立的测试库 `sales_sql` 中，用 SQL Server Management Studio（SSMS）或 `sqlcmd` 执行以下脚本。订单号由应用提供，便于在两端按同一主键核对。

```sql
USE [sales_sql];
GO
IF SCHEMA_ID(N'TBC1201E7A4') IS NULL
    EXEC(N'CREATE SCHEMA [TBC1201E7A4] AUTHORIZATION [dbo]');
GO
CREATE TABLE [TBC1201E7A4].[orders] (
    [id]   int         NOT NULL PRIMARY KEY,
    [note] varchar(32) NULL
);
EXEC sys.sp_addextendedproperty N'MS_Description', N'订单迁移演练表',
    N'SCHEMA', N'TBC1201E7A4', N'TABLE', N'orders';
EXEC sys.sp_addextendedproperty N'MS_Description', N'应用分配的唯一订单号',
    N'SCHEMA', N'TBC1201E7A4', N'TABLE', N'orders', N'COLUMN', N'id';
EXEC sys.sp_addextendedproperty N'MS_Description', N'用于核对订单变更的备注',
    N'SCHEMA', N'TBC1201E7A4', N'TABLE', N'orders', N'COLUMN', N'note';
INSERT INTO [TBC1201E7A4].[orders] (id, note) VALUES (1, 'baseline');
GO
```

## 2. 环境准备

在能连接两端数据库的 Linux 主机上部署 TiBridge CE。示例使用 `v1.1.0` 和内置 SQLite 元数据库，SQL Server 监听 `1433`，TiDB SQL 服务监听 `4000`。当前 Web 连接 SQL Server 时设置了 `encrypt=disable`，请在受控网络中部署。使用 Docker 时还需确认容器能解析并访问两个数据库地址。[Web 源库连接实现](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/web/backend/internal/ticdc/database.go)

### 方式一：使用 Linux 二进制包（bin）

准备与主机架构匹配的完整安装包和同名 `.sha256` 文件。安装包中应有 `install.sh`、`tibridge.conf`、`bin/` 和 `ui/`。如果拿到的压缩包只有三个可执行文件，可在目标架构的 Linux 构建机上进入项目根目录执行 `make package`，从 `dist/` 取完整包。安装机需要 systemd、Python 3.6+ 和 root 权限。[Linux 打包与安装说明](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/deploy/package/README.md)

```sh
# For arm64, use the matching linux-arm64 archive.
pkg=tibridge-v1.1.0-linux-amd64.tar.gz
sha256sum -c "$pkg.sha256" &&
  tar -xzf "$pkg" &&
  cd "${pkg%.tar.gz}"
```

编辑 `tibridge.conf`，设置 `INITIAL_ADMIN_USERNAME` 和 `INITIAL_ADMIN_PASSWORD`。密码至少 8 位，包含大小写字母和数字，避开用户名。默认数据目录为 `/opt/tibridge-ce/data`。

```sh
chmod 600 tibridge.conf
sudo ./install.sh
systemctl status tibridge-ce.service --no-pager
```

### 方式二：使用 Docker Compose

安装 Docker Engine 和 Compose 插件后，创建部署目录并下载[项目的 Compose 文件](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/deploy/docker/docker-compose.yaml)。

```sh
mkdir -p ~/tibridge-compose && cd ~/tibridge-compose
curl -fL -o docker-compose.yaml https://raw.githubusercontent.com/motease/tibridge-ce/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/deploy/docker/docker-compose.yaml
touch .env && chmod 600 .env
```

将以下内容写入 `.env` 并替换密码。arm64 主机使用 `v1.1.0-arm64` 标签。容器把元数据库、任务文件和日志保存在宿主机的 `DATA_DIR` 中。服务默认以 root 运行，指定 `TIBRIDGE_USER` 时要给对应用户授予数据目录的读写权限。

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

在部署主机执行以下命令。响应中的 `status` 和 `ticdc` 都应为 `ready`。

```sh
curl -fsS http://127.0.0.1:8080/api/ready
```

浏览器打开 `http://127.0.0.1:8080`，用配置的管理员账号登录。从工作电脑访问时，先运行 `ssh -L 8080:127.0.0.1:8080 用户@部署主机`，保持会话打开，再访问同一地址。

### TiDB 目标库账号和权限

`sales_mig` 存放订单，`tidb_cdc` 保存全量进度和增量检查点。由 TiDB DBA 创建专用账号，把 `192.0.2.10` 替换成 TiDB 实际看到的客户端 IP。Docker 或 NAT 部署时，通常需要填写出口地址。

```sql
CREATE DATABASE IF NOT EXISTS sales_mig;
CREATE DATABASE IF NOT EXISTS tidb_cdc;
CREATE USER 'tibridge_writer'@'192.0.2.10' IDENTIFIED BY '<替换为实际强密码>';

-- The engine creates and updates checkpoint tables on the target.
GRANT CREATE, SELECT, INSERT, UPDATE, DELETE
ON tidb_cdc.* TO 'tibridge_writer'@'192.0.2.10';
```

业务库按建表方式选择下面一组授权。首次装载使用空目标表，应用在切换前暂不写 TiDB。

**TiCDC 自动建表。** 本例使用这种方式。Engine 在业务库建表并补齐可转换的注释、自增起点等属性。

```sql
GRANT CREATE, ALTER, SELECT, INSERT, UPDATE, DELETE
ON sales_mig.* TO 'tibridge_writer'@'192.0.2.10';
```

**使用已有表。** DBA 先准备好结构兼容的空表，再逐表授权。`SELECT` 用于核对目标数据。即使业务表已经建好，检查点库仍需保留 `CREATE` 权限。[检查点表实现](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/pkg/externalsource/checkpoint.go)

```sql
GRANT SELECT, INSERT, UPDATE, DELETE
ON sales_mig.orders TO 'tibridge_writer'@'192.0.2.10';
```

用 `SHOW GRANTS FOR 'tibridge_writer'@'192.0.2.10';` 复核。选择 **系统执行建表 SQL** 时，按实际语句补充权限，例如单独建索引需要 `INDEX`。**重新全量同步** 会清空或重建目标表，确定要重做全量时，再由 DBA 核对表清单、按表临时授予 `DROP`，完成后收回。

### SQL Server 采集账号

以下示例使用 SQL Server 身份验证。由 DBA 在支持该认证方式的实例上执行，先替换密码。已有登录名或数据库用户时，确认二者映射正确，跳过对应的创建语句。

```sql
USE [master];
GO
CREATE LOGIN [tibridge_capture]
    WITH PASSWORD = '<替换为实际强密码>', CHECK_POLICY = ON;
GO
USE [sales_sql];
GO
CREATE USER [tibridge_capture] FOR LOGIN [tibridge_capture];
GRANT CONNECT TO [tibridge_capture];
GRANT SELECT ON OBJECT::[TBC1201E7A4].[orders] TO [tibridge_capture];
GO
```

**仅全量同步** 可以按表授权。用采集账号连接 `sales_sql`，执行 `SELECT TOP (1) id, note FROM [TBC1201E7A4].[orders];`。确认能读到订单后，可跳到第 3 节。

### 开启库级和表级 CDC

**可以只给一个业务库开启 CDC。** 本例只在 `sales_sql` 启用数据库级 CDC，并为订单表创建捕获实例。TiBridge Web 会检查日志 CDC 采集账号是否具备源库 `db_owner` 权限，以便管理表级捕获实例。这个角色对整个 `sales_sql` 生效，即使任务只勾选一张表，账号仍拥有该库的管理权限。[Web 启动预检](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/web/backend/internal/ticdc/database.go) · [Microsoft 库级和表级 CDC 说明](https://learn.microsoft.com/zh-cn/sql/relational-databases/track-changes/enable-and-disable-change-data-capture-sql-server?view=sql-server-ver16)

**检查版本和 Agent。** DBA 在 SSMS 中执行以下查询。Express 和 LocalDB 无法运行这条日志 CDC 链路。Standard 版至少需要 SQL Server 2016 SP1。确认 SQL Server Agent 正在运行，建议设为自动启动。

```sql
SELECT SERVERPROPERTY('ProductVersion') AS product_version,
       SERVERPROPERTY('Edition') AS edition;
SELECT servicename, status_desc, startup_type_desc
FROM sys.dm_server_services
WHERE LOWER(filename) LIKE '%sqlagent%';
```

**一次性启用库级 CDC。** 由具有 `sysadmin` 权限的 DBA 执行。日常采集使用前面创建的专用账号，仅在源业务库加入 `db_owner`。

```sql
USE [sales_sql];
GO
IF (SELECT is_cdc_enabled FROM sys.databases WHERE database_id = DB_ID()) = 0
    EXEC sys.sp_cdc_enable_db;
GO
IF IS_ROLEMEMBER(N'db_owner', N'tibridge_capture') = 0
    ALTER ROLE [db_owner] ADD MEMBER [tibridge_capture];
GO
```

**检查活动事务和服务状态。** 以下为 SQL Server 2022 的服务器级诊断权限，分别用于查看 Agent 服务和活动事务。SQL Server 2019 及更早版本按需授予 `VIEW SERVER STATE`。若未授予这些权限，DBA 需自行核实 Agent 状态，并确认启用 CDC 前已开始的写事务都已结束，再启动迁移。跨越启用时刻的事务可能只有后半段变更被捕获。[采集启动检查](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/pkg/externalsource/mssqlcdc/setup.go)

```sql
USE [master];
GO
GRANT VIEW SERVER SECURITY STATE TO [tibridge_capture];
GRANT VIEW SERVER PERFORMANCE STATE TO [tibridge_capture];
GO
```

**为订单表创建捕获实例。** 新任务首次启动时，Engine 可复用覆盖所需列的实例，也可以创建实例。本例由 DBA 提前创建，便于在全量开始前检查捕获作业和保留时间。先让涉及此表的长事务结束。已有实例时检查捕获列，保留其他任务正在使用的实例。

```sql
USE [sales_sql];
GO
IF NOT EXISTS (
    SELECT 1 FROM cdc.change_tables
    WHERE source_object_id = OBJECT_ID(N'[TBC1201E7A4].[orders]', N'U')
)
BEGIN
    EXEC sys.sp_cdc_enable_table
        @source_schema = N'TBC1201E7A4',
        @source_name = N'orders',
        @role_name = NULL,
        @supports_net_changes = 0;
END;
GO
```

Engine 逐笔读取变更，示例按项目实库用例设置 `@supports_net_changes = 0`。向导为有主键的表生成的脚本设为 `1`，会额外提供净变更查询。两种设置都能查询全部变更，每张源表最多有两个捕获实例。[项目实库用例](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/tests/ce/ordinary-tables/smoke.py) · [Microsoft 捕获实例参数](https://learn.microsoft.com/zh-cn/sql/relational-databases/system-stored-procedures/sys-sp-cdc-enable-table-transact-sql?view=sql-server-ver16)

### 检查捕获进度和保留时间

在 `sales_sql` 执行以下查询，记录 `capture_instance` 和 `min_lsn`。新建实例要等捕获作业扫描日志后才有有效起点。若一直没有起点，先检查 Agent 和捕获作业历史。

```sql
USE [sales_sql];
GO
SELECT name, is_cdc_enabled, snapshot_isolation_state_desc
FROM sys.databases WHERE database_id = DB_ID();

SELECT capture_instance, start_lsn,
       sys.fn_cdc_get_min_lsn(capture_instance) AS min_lsn,
       sys.fn_cdc_get_max_lsn() AS captured_max_lsn
FROM cdc.change_tables
WHERE source_object_id = OBJECT_ID(N'[TBC1201E7A4].[orders]', N'U');

EXEC sys.sp_cdc_help_change_data_capture
    @source_schema = N'TBC1201E7A4', @source_name = N'orders';
EXEC sys.sp_cdc_help_jobs;
GO
```

看 `cleanup` 作业的 `retention`，单位是分钟。保留时间要覆盖全量复制、追赶增量和预计的故障停机时间。例如全量预计 18 小时，追赶增量 2 小时，还要能承受 8 小时中断，就需要保留超过 28 小时（1,680 分钟）的变更，并给变更表预留空间。清理作业会按时间删除历史记录，暂停 TiBridge 任务期间也会继续清理。[CDC 作业参数](https://learn.microsoft.com/en-us/sql/relational-databases/system-stored-procedures/sys-sp-cdc-help-jobs-transact-sql?view=sql-server-ver16)

**使用 Always On 辅助副本时**，先区分读表和管理 CDC。仅全量可在允许当前连接读取的辅助副本上试迁，先确认副本已重做到业务要求的时点。SQL Server 允许在可读辅助副本上查询 CDC 数据，启用 CDC 和管理捕获实例则在主副本执行。本文的日志 CDC 任务使用可写主副本。项目验证记录未单列只读副本上的端到端 CDC。发生故障转移后，先在新主副本核实捕获和清理作业、账号映射及原位点可用性，再恢复任务。[Microsoft Always On 与 CDC 说明](https://learn.microsoft.com/zh-cn/sql/database-engine/availability-groups/windows/replicate-track-change-data-capture-always-on-availability?view=sql-server-ver16)

## 3. 创建同步任务

进入 **数据同步 → 同步任务 → 新建同步任务**。可以从 **连接管理** 选用已保存的连接，也可以像下图一样手动填写。

**源端**选 **SQL Server → 日志 CDC**。地址填 `sqlserver.example:1433`，数据库填 `sales_sql`，用户填 `tibridge_capture`。命名实例使用实际监听的 TCP 端口。只搬一次数据时，在这里改选 **全量同步**。

![新建同步任务的源端，选择 SQL Server、日志 CDC，填写 sales_sql 和采集账号。](images/sqlserver-log-source.zh.png)

**目标端**选 TiDB，填写 `tidb.example:4000`、`tibridge_writer` 和目标 Schema `sales_mig`。示例选 **TiCDC 自动建表**。已有空表时选 **使用已有表**。需要自行控制建表语句时选 **系统执行建表 SQL**，填入带库名的 TiDB 建表语句。

本例要求迁移期间表结构固定，将 **结构恢复策略** 设为 **停止并等待人工确认**，并把 **加列处理** 从默认的自动跟随改为 **加列时停止，人工处理**。全量并行读取数先用默认的 1 路，观察源库 I/O 和应用延迟后再调整。

![TiDB 目标库配置，目标为 sales_mig，自动建表，遇到结构变化或新增列时停止。](images/sqlserver-tidb-target.zh.png)

在 **对象与确认** 中点击 **连接并加载对象**，勾选 `TBC1201E7A4.orders`。确认目标为 `sales_mig.orders`，`id` 是源表主键，保留默认键配置即可。

![将 SQL Server 的 TBC1201E7A4.orders 映射到 TiDB 的 sales_mig.orders。](images/sqlserver-table-mapping.zh.png)

日志 CDC 任务可在此展开 **SQL Server 开启项与授权 SQL**，点击 **下载 .sql**，把按当前表清单生成的脚本交给 DBA。登录名需提前创建。用 `sysadmin` 在 SSMS 原样执行下载的脚本，默认只检测权限。按 `MISSING` 和 `NOTE` 逐项处理后再复检。页面下方的 **配置与最小授权 SQL** 包含实际授权和开通操作，执行前先核对库名、账号和表名。[检测脚本生成逻辑](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/web/frontend/src/sync/mssql-grant-script.ts)

![SQL Server 开启项与授权 SQL 页面，包含预检清单、权限检测脚本下载入口和只读检查 SQL。](images/sqlserver-cdc-grants.zh.png)

点击 **创建同步任务**，进入任务详情后点击 **启动**。若预检失败，按提示检查业务库的 CDC 开关、采集账号、Agent 状态和表键，修正后重新启动原任务。

## 4. 检查全量和增量数据

在任务详情查看 **结构同步** 和 **全量复制**。下图是项目中的另一项 SQL Server 迁移任务，63 张表的结构均已就绪，其中 22 张已完成全量复制。此时仍在复制存量数据，增量写入为 0。本文只选了订单表，等两项进度都到 `1/1` 后，再核对目标表。若出现 DDL 警告，展开查看索引、默认值和自增属性的处理结果。

[![任务进度通用界面，显示结构、全量、增量和逐表明细。](images/sync-img-4.png)](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/docs/images/sync-img-4.png)

在 TiDB 检查目标表和第一笔订单。演练表应有主键 `id`，订单 `1` 的备注应为 `baseline`。仅全量任务到这里就可以做数据校验。

```sql
SHOW CREATE TABLE sales_mig.orders;
SELECT id, note FROM sales_mig.orders WHERE id = 1;
```

**验证增删改。** 在 SQL Server 演练库 `sales_sql` 中使用有写权限的业务账号，确认两端都没有订单 `900001`。以下各行单独执行并提交。每次都等 TiDB 查到预期结果，再执行下一行。

| 在 SQL Server 执行 | 在 TiDB 执行 `SELECT note FROM sales_mig.orders WHERE id = 900001;` |
| --- | --- |
| `INSERT INTO [TBC1201E7A4].[orders] (id, note) VALUES (900001, 'created');` | 返回 `created`。 |
| `UPDATE [TBC1201E7A4].[orders] SET note = 'updated' WHERE id = 900001;` | 返回 `updated`。 |
| `DELETE FROM [TBC1201E7A4].[orders] WHERE id = 900001;` | 使用物理删除时返回零行。 |

如果 TiDB 迟迟查不到预期结果，先在 SQL Server 核实这笔订单是否已被捕获。下面的查询适用于按第 2 节脚本创建的默认捕获实例。若实例名称不同，将函数名中 `get_all_changes_` 后面的部分和 `@instance` 一并替换。大库查询时请缩小 LSN 范围。

```sql
USE [sales_sql];
GO
DECLARE @instance sysname = N'TBC1201E7A4_orders';
DECLARE @from_lsn binary(10) = sys.fn_cdc_get_min_lsn(@instance);
DECLARE @to_lsn binary(10) = sys.fn_cdc_get_max_lsn();
SELECT __$start_lsn, __$operation, id, note
FROM cdc.fn_cdc_get_all_changes_TBC1201E7A4_orders(@from_lsn, @to_lsn, N'all')
WHERE id = 900001
ORDER BY __$start_lsn, __$seqval;
GO
```

演练的三次提交都被捕获后，`__$operation` 依次为 `2`（新增）、`4`（更新后）和 `1`（删除）。记下最后一行的 `__$start_lsn`，可用它核对 TiDB 的写入进度。[CDC 变更查询和操作码](https://learn.microsoft.com/en-us/sql/relational-databases/system-functions/cdc-fn-cdc-get-all-changes-capture-instance-transact-sql?view=sql-server-ver17)

**区分捕获进度和写入进度。** `sys.fn_cdc_get_max_lsn()` 表示 SQL Server 捕获作业已经处理到哪里。要确认某笔订单已写入 TiDB，按主键回读，并查看目标检查点。任务详情的 **SQL Server CDC 捕获实例** 卡片列出进程名和实际绑定的捕获实例。把下例中的 `<进程名>` 换成卡片里的进程名。

```sql
SELECT applier_name, position_file, updated_at
FROM tidb_cdc.external_source_checkpoint
WHERE applier_name = '<进程名>';
```

全量期间 `position_file` 以 `snapshot/` 开头。进入常规增量阶段后，格式为 `恢复分支 GUID/提交 LSN`。取末尾 20 位十六进制数，与上面删除操作的 `__$start_lsn` 去掉 `0x` 后比较。两者必须来自同一数据库、同一恢复分支。检查点达到或超过该 LSN，且 TiDB 已查不到订单 `900001`，才算验证了最后这次删除。[检查点格式](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/pkg/externalsource/mssqlcdc/position.go) · [SQL Server → TiDB 实库演练](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/tests/ce/ordinary-tables/README.md#sql-server--tidb)

## 5. 停写、核对和切换

1. 暂停向所选 SQL Server 表写入的应用、定时作业和批处理，等在途事务全部提交或回滚。保留 Agent 捕获作业，日志 CDC 任务继续运行。
2. 记录最后几笔订单的主键和预期结果，确认捕获作业已处理这些事务，在 TiDB 逐笔回读，特别检查最后的更新和删除。确认任务没有失败表或未处理的积压。
3. 打开 **数据校验**，选择全部待切换表，清除试迁时的过滤条件，执行核对。有差异时按主键检查列值、时间精度、映射和延迟。确认以 SQL Server 为准后再修复，修复完成后重新核对全部待切换表。
4. 核对通过后保存检查点和校验结果，停止同步任务，SQL Server 继续停写。若业务使用 `IDENTITY`，核实 TiDB 下一个可分配值，避免复用已发出的订单号。把应用切到 TiDB，验证关键查询、第一笔写入和主键生成，再恢复作业。
5. 若校验未通过，先在 SQL Server 恢复业务。若切换后 TiDB 已有新写入，回切前先处理这些数据。回退窗口结束后，由 DBA 确认其他任务是否还在读同一捕获实例，再决定是否停用 CDC、回收迁移账号权限。

[![数据校验通用界面，选择本次需要核对的表。](images/validation-img-2.png)](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/docs/images/validation-img-2.png)

## 常见问题

| 现象 | 检查和处理 |
| --- | --- |
| 能查订单表，日志 CDC 预检仍提示缺少权限 | 确认 Web 连接的数据库为 `sales_sql`。用采集账号执行 `SELECT DB_NAME(), USER_NAME(), IS_ROLEMEMBER('db_owner');`，检查当前数据库用户和角色。 |
| 任务一直显示等待 LSN | 查看 Agent 服务、捕获作业历史和 `sys.dm_cdc_errors`。新建实例需要等待首次扫描。已有业务变更却看不到捕获进度时，先处理捕获作业错误。 |
| 提示等待捕获空位 | 在任务详情核对同一表的两个捕获实例及使用者。已停止的进程也可能需要原实例恢复，确认所有使用者都已退出且无需续跑后再回收。 |
| 短时断网，或重启后提示 CDC 历史缺失 | 保留任务目录、检查点和原捕获实例。连接恢复且历史完整时，从原任务恢复。如果检查点之后需要读取的第一条 LSN 已早于捕获实例的 `min_lsn`，增加保留时间也找不回已清理的数据。确认目标表处理方式后重新全量。 |
| 表没有可靠唯一键 | 优先补齐稳定键。若选择按整行内容生成行键，先由 DBA 评估并开启 `ALLOW_SNAPSHOT_ISOLATION`，再验证全量期间的并发写入。未启用时，同一行可能被全量和增量重复写入。[整行键处理](https://github.com/motease/tibridge-ce/blob/58ec78538f9c7c61372dc71bab14dc3d5f7cf40e/engine/pkg/externalsource/mssqlcdc/gate.go) |
