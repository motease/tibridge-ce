# TiBridge CE 开源异构数据库迁移与同步平台

TiBridge CE 是 TenSafe 维护的 TiBridge DTS 开源版，面向 MySQL、Oracle、PostgreSQL、SQL Server 和 TiDB 之间的普通表迁移与持续单向同步。团队可以在自己的网络内部署，通过 Web 控制台完成连接配置、表结构迁移、全量复制、增量同步和数据校验。

在同时维护多种数据库的团队里，迁移工具往往也得准备好几套。Oracle 依靠 LogMiner 解析 redo，PostgreSQL 通过逻辑复制输出变更，SQL Server 则有自己的 CDC 变更表。TiBridge CE 把这些差异放在各自的采集器里。**换一类源库，团队仍然可以沿用同一套表映射、运行监控和数据校验流程。**

## 系统架构

![TiBridge CE 系统架构。上方是 Web 管理端，中间是外部源库到 TiDB 的数据流，下方是 TiDB 作为源库时的原生同步路径。](images/tibridge-ce-architecture.zh.svg)

TiBridge CE 由 **Web 管理端**和**同步引擎 Engine** 两个组件组成。以四种外部源库迁入 TiDB 为例，Web 管理任务，Engine 直接连接源库和目标库。业务数据从源库经过引擎写入目标库，全量复制和增量同步都不需要浏览器保持在线。

**Web 管理端**采用 Vue 3、TypeScript 和 Go 开发。用户在页面上选表、配置映射，后端在启动前检查源库日志、账号权限和目标表条件，随后把任务交给 Engine 执行。管理端默认用 SQLite 保存元数据，也可以接入已有的 MySQL 或 PostgreSQL。

**TiBridge Engine** 基于 PingCAP TiCDC 开发。外部源采集器把各自的日志事件整理成统一的事务和行变更，引擎按映射规则转换字段值，再交给目标库对应的写入模块。Engine 也提供独立的命令行入口，方便把同步、核对和修复接入已有运维脚本。

## 五种数据库如何衔接全量与增量

一次性迁移归档表，可以选择**全量同步**。需要在迁移期间继续写入源库时，可以选择**日志 CDC**。引擎在复制存量数据时确定增量从哪里开始读，再接续处理新增、更新和删除。这样，耗时的全量复制可以提前进行，业务切换时主要处理最后一批变更和数据核对。

![新建同步任务时选择源库类型和采集模式，图中选择了 MySQL 和日志 CDC。](images/sync-img-1.png)

不同数据库记录变更的方式不同，TiBridge 按源库的机制确定全量和增量的衔接位置。

| 源库 | 全量读取 | 增量采集 |
| --- | --- | --- |
| MySQL | 建立 InnoDB 一致性快照，记录对应的 binlog 位置 | 从该位置读取 ROW 格式的 binlog 事件 |
| Oracle | 固定 SCN，通过 Flashback 读取历史数据 | 使用 LogMiner 解析 redo，按事务提取已提交的变更 |
| PostgreSQL | 用同一份导出快照读取所选表，记录对应的 LSN | 源库内置插件 `pgoutput` 输出行变更，Engine 接收后写入目标库 |
| SQL Server | 先记录 CDC 已捕获的最大 LSN，再按键分块读表 | 按提交 LSN 读取 CDC 变更表，处理扫描期间重叠的变更 |
| TiDB | 固定时间戳（TSO），读取同一时点的数据 | 原生 TiCDC 复制任务从同一 TSO 接续 |

项目团队已通过 Web 管理端验证了 MySQL、Oracle、PostgreSQL 和 SQL Server 到 TiDB 的普通表同步。对于仍从传统数据库取数的报表系统，TiDB 也可以作为源库。团队已通过命令行验证了 TiDB 到 MySQL、PostgreSQL、Oracle 和 SQL Server 的同步。试迁前，请核对两端的数据库版本、主键和字段类型。

## 表结构迁移和数据校验共用一份映射

跨库迁移时，源表和目标表经常有不同的命名规范。TiBridge 支持调整目标库名、表名和列名，忽略不需要迁移的列，并为指定字段设置目标类型。目标端可以使用 DBA 预先准备的空表，也可以由引擎根据映射自动建表。迁入 TiDB 时，还可以让任务执行自定义建表 SQL。

下面是从 MySQL 迁入 TiDB 的配置界面。选表前可以查看 binlog 格式、行镜像和采集账号的权限检查结果。选表后，在同一页就能配置列改名、忽略源列和目标列类型。

![对象与确认页面展示 MySQL 日志配置、权限检查结果，以及每张表的字段映射。](images/sync-img-3.png)

一列数据改名后，全量复制和后续增量都会写入指定的目标列。执行校验时，核对工具也会按这份映射匹配两端字段。这样，DBA 调整一次列名，验收时就不必再单独维护一份字段对照表。

## 从任务进度看到数据库负载

任务详情把结构准备、全量复制和增量写入分开展示。下图的 SQL Server 到 TiDB 任务中，63 张表的结构都已就绪，其中 22 张已完成全量复制。展开逐表明细，可以继续查看每张表的复制状态和已处理行数。

![同步任务详情展示结构同步、全量复制、增量写入和逐表明细。](images/sync-img-4.png)

全量阶段可以在创建任务时设置读取并行数。遇到源库业务高峰，运行中也能调低复制速度。进入增量阶段后，关注点会转到同步吞吐、事务应用延迟和最近一次检查点的更新时间。

**运行监控**把这些趋势与采集进程的 CPU、内存等指标放在同一时间轴上。配置数据库监控指标后，还能对照两端的资源使用情况。遇到吞吐下降时，可以先判断变化发生在哪个环节，再决定是否调整任务参数。

![运行监控展示同步吞吐、事务应用延迟、恢复点和采集进程资源使用趋势。](images/monitor-img-1.png)

## 断点恢复以目标端的写入进度为准

外部源任务写入 TiDB 时，Engine 会在目标端保存检查点。默认的 `tidb_cdc` 库记录同步进度，Web 元数据库则保存连接和任务配置。两处信息在恢复时各有用途。

这里有一个影响恢复正确性的细节。引擎可以并发写入，排在后面的事务有时会先完成。**只有前面的事务也都写入成功，检查点才会向前推进。** 这样，恢复时就不会因为后面的事务先完成而跳过前面尚未写入的数据。

增量阶段发生中断，原任务、检查点和对应的源端日志仍然有效时，可以从已记录的位置继续同步。若所需日志已经被清理，无法从原位点续读，就需要重新建立全量基线。

## 切换前按表校验，按范围修复

在控制台里可以选择整批表，也可以指定表和过滤条件，先核对重点业务数据。若两端有差异，确认以源库为准后，可按上一次校验的范围修复目标数据，再次运行校验确认结果。

![数据校验结果页展示本次校验范围、逐表日志和一致性结论。](images/validation-img-4.png)

试迁时可以缩小范围，快速验证字段转换和映射。正式切换前，建议暂停源端业务写入，等待在途事务结束和增量追平，清除试迁时的过滤条件，再核对全部待切换表。

**迁移指南**　[Oracle 到 TiDB](https://github.com/motease/tibridge-ce/blob/v1.2.0/docs/migrate-oracle-to-tidb.zh.md) · [PostgreSQL 到 TiDB](https://github.com/motease/tibridge-ce/blob/v1.2.0/docs/migrate-postgresql-to-tidb.zh.md) · [SQL Server 到 TiDB](https://github.com/motease/tibridge-ce/blob/v1.2.0/docs/migrate-sqlserver-to-tidb.zh.md)

## 部署与开源社区

TiBridge CE 提供 [Linux 二进制安装包](https://github.com/motease/tibridge-ce/blob/v1.2.0/deploy/package/README.md) 和 [Docker Compose](https://github.com/motease/tibridge-ce/blob/v1.2.0/README.zh.md#docker-compose) 两种部署方式。x86_64（amd64）使用 `v1.2.0` 镜像，aarch64（arm64）使用 `v1.2.0-arm64` 镜像。以外部数据库迁入 TiDB 为例，准备一台可以访问两端数据库的 Linux 主机，即可部署管理端和同步引擎。

首次评估建议选择有稳定主键、字段类型能代表实际业务的普通表。表结构、全量和增量可以放在同一次试迁中验证。视图、存储过程和应用里的数据库专用 SQL 需要另外评估。

TiBridge CE 由 TenSafe 维护，采用 Apache License 2.0 开源。

**[项目主页](https://github.com/motease/tibridge-ce/blob/main/README.zh.md)** · [下载发行包](https://github.com/motease/tibridge-ce/releases) · [提交问题](https://github.com/motease/tibridge-ce/issues)

欢迎加入 TiBridge 数据同步 QQ 群 **163978436**，交流数据库适配、迁移测试和部署实践。

![TiBridge 数据同步 QQ 群二维码](images/qq-group-qrcode.svg)
