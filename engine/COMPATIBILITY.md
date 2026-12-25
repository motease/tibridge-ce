<!-- Copyright 2026 TenSafe, Inc. -->

# 普通表兼容范围

以下为第 22 份 v1.0 候选的单向普通表实测库对和代表类型。四大库 → TiDB 为首发推广主线。选用列出的数据库版本、稳定表结构和可靠主键。源端日志保留应覆盖全量切点及故障恢复窗口。正式支持范围以发行公告为准。

| 源 → 目标 | 实测版本 | 普通表类型和接续条件 |
| --- | --- | --- |
| Oracle → TiDB | Free 23.26.3 → 8.5.8 | `NUMBER(9)` 主键、`VARCHAR2(32)`。固定 SCN、Flashback、LogMiner，源启用归档、强制日志及表级全列补充日志。 |
| MySQL → TiDB | 8.4.13 → 8.5.8 | `INT` 主键、`VARCHAR(32)`。InnoDB、ROW binlog、FULL 行镜像和一致快照。 |
| SQL Server → TiDB | 2022 `16.0.4255.1` → 8.5.8 | `int` 主键、可空 `varchar(32)`。启用库表 CDC、运行 SQL Server Agent、保留捕获实例的 LSN。 |
| PostgreSQL → TiDB | 16.16 → 8.5.8 | `integer` 主键、`varchar(32)`、`numeric(18,5)`、`bytea`。导出一致快照、pgoutput、复制槽及完整行身份。 |
| PostgreSQL → MySQL | 16.16 → 8.4.13 | `integer` 主键、可空 `varchar(32)`。同上，并按自助示例配置 MySQL UTC 会话。 |
| TiDB → MySQL | 8.5.8 → 8.4.13 | `INT` 主键、`VARCHAR(32)`、`DECIMAL(18,5)`、`VARBINARY(8)`。预建空 InnoDB 表。 |
| TiDB → PostgreSQL | 8.5.8 → 16.16 | `INTEGER` 主键、`VARCHAR(32)`、`NUMERIC(18,5)`、`BYTEA`。预建空表，明确目标数据库及 schema。 |
| TiDB → Oracle | 8.5.8 → Free 23.26.3.0.0 | `NUMBER(10,0)` 主键、`VARCHAR2(32 CHAR)`、`NUMBER(18,5)`、`RAW(8)`。预建空表，使用明确的 PDB 服务及 `oracle-strict=true`。 |
| TiDB → SQL Server | 8.5.8 → 2022 Developer `16.0.4255.1` | `INT` 主键、`NVARCHAR(64)`、`DECIMAL(12,2)`、`VARBINARY(16)`。预建空表，URI 显式提供目录原名 `database`。 |

## 自动建表时的列默认值

普通表全量和日志同步按最终映射的列名、类型和目标库能力转换默认值。自动建表前会先检查同一批映射表。发现无法保留的默认值时，预检会列出表、列、默认值和原因。可调整列映射，或提供目标库建表 SQL。使用已有表或预置 SQL 时，列默认值由用户维护。已有恢复点的任务不会在续传时补写默认值。

命令行可在 `sync` 或 `snapshot` 原有参数上加 `--create-target-tables --check-defaults-only`，只检查建表转换。TiDB 到 TiDB 的原生日志同步直接沿用源表定义。

如已核对业务影响，可在 **任务配置 → 目标表准备方式** 勾选 **允许此任务有损转换默认值**，命令行对应 `--allow-default-loss`。该选项默认关闭，仅允许以下处理，其他不支持的表达式仍会报错。

- 目标不支持文本常量默认值时，省略相应的 `TEXT` 系列列默认值。应用直接写入目标表时需显式传值。
- Oracle 的 `VARCHAR2` 列允许空字符串转为 `NULL` 时，可同步为可空列并使用 `DEFAULT NULL`。行键和严格写入检查仍然生效。
- MySQL 兼容目标不支持 UTC 时间表达式时，可使用 `CURRENT_TIMESTAMP`。依赖该默认值的写入连接应使用 UTC 时区。

## 配置及连接

- 使用显式可靠键、兼容的目标表结构和已验证的列类型。暂停源表结构变更和目标外部写入。应用可能分批可见，核对和修复应选择可比时点并确认权威端。SQL Server 稳定结构模式使用 `--schema-recovery=off --mssql-added-columns=stop` 与 `schema_drift=block`。
- 外部源 `sync`、预建目标表和 `sync-cmp --fix` 使用普通源表。提供视图或视图定义时会报错。映射 JSON 拒绝未知字段，例如 `row_filter`。PostgreSQL 的 publication 需发布全部行和列。逐表核对和修复应选定稳定表结构并停止目标外部写入。
- Oracle 源快照、LogMiner 和核对走普通 TCP，没有源证书校验配置。使用受控网络，或由部署环境提供源通道传输保护。TiDB 目标的写入、检查点和核对是独立连接，启用 TLS 时分别配置可信 CA 和服务身份校验。
- Oracle 普通表支持 `--snapshot=auto`、`--snapshot=truncate` 和 `--snapshot=none`。`--object-failure-policy=isolate` 只适用于 Oracle LogMiner 的显式普通表映射、初始快照及 MySQL 兼容目标，要求独立的 `--object-state-file`。
- MySQL 兼容检查点库已建 `external_source_oracle_dictionary` 表时，共用该库的普通同步账号需要读取 `applier_name` 列。支持列级授权的目标可仅授予 `SELECT (applier_name)`，例如 TiDB 8.5.6 起。目标不支持列级授权时，可授予该表的 `SELECT`，也可在命令行创建任务时配置独立检查点库。同一检查点库下为各任务分配唯一 `--applier-name`。受管 Oracle 任务仍需读取完整身份和持久化登记所需权限。[TiDB 列级授权](https://docs.pingcap.com/tidb/stable/column-privilege-management/)
- 四条 TiDB 源端路线使用 classic 架构的默认 keyspace。源 SQL、PD 和 TiCDC 属于同一个源集群。源 SQL 账号须能读取源表历史及 `INFORMATION_SCHEMA.CLUSTER_INFO`，TiDB 8.5.8 实测须有源表 `SELECT` 和全局 `PROCESS`。预建空目标表，使用可无损承载的同名同序字段和可分页的精确数值主键。引导按同一表集从固定 TSO 接续原生 changefeed。
- MySQL 目标设 `lower_case_table_names=0`，字符列与源端采用相同字符集及排序规则，实测为 `utf8mb4` 和 `utf8mb4_bin`。账号须直接具备全局 `SELECT` 与表级、库级或全局 `TRIGGER`，以及业务表写入和 `tidb_cdc` 记账权限。全局读取会覆盖同实例其他库。仅通过角色授权或部分撤回的全局授权无法通过校验。
- PostgreSQL 账号须能访问目标数据库、schema、列及键目录，具备目标写入和记账对象权限。Oracle 使用可读写主库 PDB，账号另需读取 `SYS.V_$DATABASE`、`SYS.V_$PDBS`、`SYS.V_$PDB_INCARNATION` 以核验身份。SQL Server 账号另需读当前数据库的 `sys.database_recovery_status`，并具备表目录、业务表写入和记账权限。各路线按实际证书回执限定 TLS 范围。

[四种外部源实库指引](tests/ce/ordinary-tables/README.md) · [连接安全用法](tests/ce/ordinary-tables/NETWORK-TLS.md) · [TiDB 源实库指引](tests/ce/tidb-source/README.md)

## Oracle 11g 非 CDB 目标

开发版也支持通过 `bootstrap-tidb` 连接 Oracle 11g 非 CDB 的可读写主库。目标 URI 使用实际服务名并设置 `oracle-strict=true`，预建表、键和类型的要求沿用 Oracle 严格模式。目标账号需能读取 `SYS.V_$VERSION` 和 `SYS.V_$DATABASE` 以核验版本、主库角色和数据库身份。恢复时绑定 DBID、RESETLOGS_CHANGE#、DB_UNIQUE_NAME 和登录账号。PDB 路线继续使用其独立的容器及 incarnation 校验。

## 独立 TiDB 目标

开发版使用 `tidb://user@host:4000/?time-zone=UTC` 指定独立 TiDB 集群。使用 TLS 时采用 `tidb+ssl://`，在目标 URI 文件中配置可由 CLI 和 TiCDC 服务读取的绝对 CA 路径。目标地址应始终指向同一个集群。引导根据实际 SQL 连接读取 `mysql.tidb` 中的集群 ID，校验其与源 PD 集群不同，并把目标身份绑定到该次引导的持久状态。中断续跑沿用原目标、状态文件和 TSO。

预建结构一致的空普通表，使用显式主键，保持表结构稳定并暂停其他目标写入。目标账号具备直接且无限制的全局 `SELECT`，用于核验身份及依赖目标表的外键。另需目标表写入和原生 TiCDC 记账对象所需权限。目标需启用 `tidb_enable_metadata_lock`，且 `tidb_super_read_only` 与 `tidb_restricted_read_only` 均关闭。目标表拒绝临时表、自动分配键、外键、触发器、TTL、分区和第二唯一键。
