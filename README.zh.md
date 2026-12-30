# TiBridge CE

简体中文 · [English](README.md)

TiBridge CE 是 TiBridge DTS 的开源版。通过 Web 控制台，你可以一次性复制普通表，也可以使用基于日志的变更数据捕获（CDC）持续同步。切换业务前，可按表或按行核对源库与目标库的数据。

[Docker Compose](#docker-compose) · [Linux 安装包](#linux-安装包) · [下载版本](https://github.com/motease/tibridge-ce/releases) · [实测库对与前置条件](engine/COMPATIBILITY.md)

已有一致的目标数据时，参阅[仅增量同步、起点配置与业务回退](docs/incremental-rollback.zh.md)。

## 迁移到 TiDB

**[MySQL → TiDB：用两笔订单验证同步](#从-mysql-同步订单到-tidb)**。先全量复制第一笔订单，再在 MySQL 新增第二笔。到 TiDB 查询两笔订单，验证增量同步是否生效。

其他源库实战：[PostgreSQL → TiDB](docs/migrate-postgresql-to-tidb.zh.md) · [SQL Server → TiDB](docs/migrate-sqlserver-to-tidb.zh.md) · [Oracle → TiDB](docs/migrate-oracle-to-tidb.zh.md)。

如果 **TiDB 是源库**，请看 [TiDB 作为源库的实库示例](engine/tests/ce/tidb-source/README.md)。不同库对支持的字段类型和配置要求有所不同。

## 主要能力

- **结构迁移与映射**。支持使用已有目标表，或按映射自动建表。可调整表名和字段名，字段类型、主键、索引及默认值的迁移能力因库对而异。
- **全量与增量同步**。一次性迁移选“全量同步”。源库持续写入时可选“日志 CDC”，完成全量后接续同步新增、更新和删除。全量复制支持配置读取速度和并行数。
- **监控与断点恢复**。按表查看结构准备、全量复制和增量进度。检查点和对应源库日志仍可用时，可从中断位置继续同步。
- **数据校验与修复**。按表或过滤条件比较两端数据，确认以源库为准后，可在同一范围修复目标端差异。

## 给运行中的任务加表

在日志 CDC 任务的 **任务配置 → 同步对象** 中点击 **动态加表**，选择一张源表，核对目标库和表名后点击 **添加并启动同步**。需要更多表时重复此操作。原表继续同步，新增表独立执行全量复制，并从自己的快照位置接续增量。

- 仅增量和反向任务保留现有基线，不支持触发全量复制的动态加表。创建关联反向任务前，请先完成新增表交接，确保反向映射包含所有表。
- 使用独立的空目标表。自动建表模式可创建缺失的表。原任务使用预建表或自定义建表 SQL 时，应先建好新增目标表。自定义 SQL 仅管理原表。合并后重新全量会保留新增目标表的结构并清空数据。
- 新增表先使用独立采集进程和检查点。请预留连接和日志保留空间，PostgreSQL 每张新增表还需要一个复制槽和一个 WAL sender。跨进程的变更可能在不同时间写入目标端。
- 新表全量完成且交接位点之前的变更已落盘后，原采集进程自动接管，原表继续同步。交接方式取决于源库，沿用任务的目标库和字段映射。升级前已启动的进程需重启一次以加载新版。
  - **MySQL** 核对服务器身份、binlog 文件和偏移量。**PostgreSQL 11 及以上** 核对发布成员和 WAL 位点。持续写入时，临时进程会选定一笔已提交事务，等目标端保存位点后交接，再释放临时复制槽和发布。
  - **SQL Server** 核对数据库、CDC 捕获实例和完整的 LSN 窗口。**Oracle** 同时检查已提交的 SCN 和未结束事务仍需的最早重做日志位置，再扩展 LogMiner 采集范围。固定 SCN 全量模式以目标库已持久化的窗口为准，重启后复用原采集缓冲区。
  - **TiDB** 在新增表的 changefeed 追平记录的 TSO 后，由原进程统一监控。远端仍保留各自的 changefeed 和检查点，加表期间无需暂停或修改原订阅。
- 适用于表结构稳定的普通表。无法确认安全位点时，新表继续独立同步并等待交接。Oracle 开启逐对象隔离时，只有主采集组接管新增表，失败表重试进程独立运行。固定 SCN 融合采集支持按提交位点和唯一键回读的大对象表。MySQL GTID 故障切换、PostgreSQL 严格有序提交、特殊行键或无法安全回读的大对象映射、建表策略不一致等场景保留独立采集。
- 原表与新增表在 **同步进度** 和 **任务配置** 中一起列出。进度和写入行数按任务汇总，检查点按采集进程展示。失败后可在对应表行单独重试，首次启动前预检失败还可取消加表。暂停、恢复、停止和删除任务会同时管理新增表。
- 手动校验默认选中全部表，也可单独选表。定时校验包含新增表。差异修复和复检沿用上次校验的对象范围。克隆会将所有表复制到新任务的初始映射中，不复制运行状态和检查点。
- **重新全量同步** 会清理确认清单内的全部目标表及对应检查点。请先暂停或停止任务，核对清单和表结构处理方式后再确认。所有表随后重新全量，并从各自的新检查点接续增量。

## 快速开始

任选一种部署方式。部署主机须能访问源库和目标库。使用 Docker 时，请确认容器也能连通两端。

### Linux 安装包

在使用 systemd 的 Linux 主机上准备完整安装包和同名 `.sha256` 文件。可查看[发布页](https://github.com/motease/tibridge-ce/releases)，也可在对应架构的主机上，从 `v1.2.0` 分支根目录执行 `make package`，在 `dist/` 中获取这两个文件。以下示例适用于 x86_64（amd64）。在 aarch64（arm64）主机上，请将第一行改为 `pkg=tibridge-v1.2.0-linux-arm64.tar.gz`。

```sh
pkg=tibridge-v1.2.0-linux-amd64.tar.gz
sha256sum -c "$pkg.sha256" &&
  tar -xzf "$pkg" &&
  cd "${pkg%.tar.gz}"
```

编辑 `tibridge.conf`，设置 `INITIAL_ADMIN_USERNAME` 和 `INITIAL_ADMIN_PASSWORD`，再执行安装。配置外部元数据库、升级或查看服务日志时，参阅[安装与升级说明](deploy/package/README.md)。

```sh
chmod 600 tibridge.conf
sudo ./install.sh
```

### Docker Compose

在 Linux 主机上将 [v1.2.0 的 Compose 模板](https://raw.githubusercontent.com/motease/tibridge-ce/8391be689a0d529c3ebca7a25afdbda83b5cc1ef/deploy/docker/docker-compose.yaml)保存为 `docker-compose.yaml`。在同一目录创建 `.env` 并替换密码占位符。密码至少 8 位，包含大小写字母和数字，且不能包含用户名。

在部署主机上运行 `uname -m`。下面的 `.env` 默认使用 x86_64（amd64）镜像。若结果为 `aarch64`（arm64），请注释第一条 `TIBRIDGE_IMAGE`，再取消第二条的注释。

```dotenv
# x86_64 (amd64)
TIBRIDGE_IMAGE=registry.cn-hangzhou.aliyuncs.com/tibridge/tibridge-ce:v1.2.0
# aarch64 (arm64)
# TIBRIDGE_IMAGE=registry.cn-hangzhou.aliyuncs.com/tibridge/tibridge-ce:v1.2.0-arm64
INITIAL_ADMIN_USERNAME=admin
INITIAL_ADMIN_PASSWORD='替换为实际密码'
```

启动前，用 `docker compose config --images` 核对实际镜像地址。

```sh
chmod 600 .env
docker compose config -q &&
  docker compose pull &&
  docker compose up -d &&
  docker compose ps
```

SQLite 元数据库和任务状态默认保存在 `./data`。可通过 `.env` 中的 `DATA_DIR` 指定持久化目录，通过 `WEB_HOST` 和 `WEB_PORT` 调整监听地址和端口。

#### 升级已有 Compose 部署

1. 在控制台暂停运行中的同步任务，确认断点已保存。备份原 `.env`、数据目录和元数据库。使用外部元数据库时，请单独备份该数据库。
2. 在原部署目录中，只更新 `.env` 的 `TIBRIDGE_IMAGE`，保留原 `DATA_DIR` 和数据库连接配置。运行 `docker compose config --images` 核对镜像，再执行 `docker compose pull && docker compose up -d`。
3. 从容器内检查版本和就绪状态。即使修改了宿主机的 `WEB_PORT`，以下命令仍使用容器端口 `8080`。

```sh
docker compose exec -T tibridge wget -qO- http://127.0.0.1:8080/api/health
docker compose exec -T tibridge wget -qO- http://127.0.0.1:8080/api/ready
```

确认 `version` 为目标版本，且 `status` 和 `ticdc` 均为 `ready`。登录后核对原任务及断点，再恢复同步。若任务列表意外为空，先检查数据目录挂载和元数据库连接，避免重复创建任务。

### 检查服务并登录

在部署主机运行 `curl -fsS http://127.0.0.1:8080/api/ready`。返回的 `status` 和 `ticdc` 都为 `ready` 时，在本机打开 [http://127.0.0.1:8080](http://127.0.0.1:8080)，用配置的管理员账号登录。

## 从 MySQL 同步订单到 TiDB

准备 MySQL 8.4 和 TiDB 测试实例。源库启用 binlog，设置 `binlog_format=ROW`、`binlog_row_image=FULL`、`binlog_row_metadata=FULL`，并将 `binlog_row_value_options` 留空。在目标 TiDB 中建好 `sales_demo` 数据库。在 MySQL 测试库中建立一张有主键的 InnoDB 表，并写入一条初始数据。

```sql
CREATE TABLE orders (id INT PRIMARY KEY, note VARCHAR(32)) ENGINE=InnoDB;
INSERT INTO orders (id, note) VALUES (1, 'initial order');
```

1. 在 **连接管理** 中添加 MySQL 和 TiDB 连接。MySQL 采集账号需要全局复制权限及源库的读取、锁表权限。TiDB 账号需要在目标库建表和读写，以及在默认检查点库 `tidb_cdc` 创建和读写状态表。
2. 打开 **数据同步 → 同步任务 → 新建同步任务**，选择 MySQL 源库和 **日志 CDC**。目标选择 TiDB，并选择 **TiCDC 自动建表**。
3. 在 **对象与确认** 中勾选 `orders`，把目标映射为 `sales_demo.orders`，创建并手动启动任务。
4. 在任务详情确认全量复制完成，到 TiDB 执行 `SELECT id, note FROM sales_demo.orders ORDER BY id;`，应看到 `id = 1`。然后在 MySQL 执行 `INSERT INTO orders (id, note) VALUES (2, 'new order');`。增量追平后在 TiDB 重跑查询，应看到两条记录。

![同步任务详情，显示结构、全量和增量进度](docs/images/sync-img-4.png)

## 从源码构建

需要 [engine/go.mod](engine/go.mod) 指定的 Go 工具链、GNU Make、Node.js 20 和 npm。在仓库根目录运行 `make build` 构建引擎和 Web 控制台，运行 `make test` 执行测试。在目标架构的 Linux 主机上运行 `make package`，可在 `dist/` 生成安装包和校验文件。

## 更多文档

- [数据库兼容性与源库要求](engine/COMPATIBILITY.md)
- [数据同步、校验与修复示例](engine/tests/ce/ordinary-tables/README.md)

## 社区与许可证

TiBridge CE 由 TenSafe 维护，引擎基于 PingCAP TiCDC。[Apache License 2.0](LICENSE) · [商标政策](TRADEMARK.md) · [Engine NOTICE](engine/NOTICE) · [Web NOTICE](web/NOTICE)

[私下报告安全问题](SECURITY.md)

TiBridge 数据同步 QQ 群 **163978436**

![TiBridge 数据同步 QQ 群 163978436 的入群二维码](docs/images/qq-group-qrcode.svg)
