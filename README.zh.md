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

## 快速开始

任选一种部署方式。部署主机须能访问源库和目标库。使用 Docker 时，请确认容器也能连通两端。

### Linux 安装包

在使用 systemd 的 Linux 主机上，从[发布页](https://github.com/motease/tibridge-ce/releases)下载完整安装包和同名 `.sha256` 文件。以下以 v1.1.0 的 amd64 包为例，arm64 主机请替换包名。

```sh
pkg=tibridge-v1.1.0-linux-amd64.tar.gz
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

在装有 Docker Compose 的 Linux 主机上，将 [v1.1.0 的 Compose 模板](https://raw.githubusercontent.com/motease/tibridge-ce/890846fdc5735d2de3b5ee91c423b7382636440a/deploy/docker/docker-compose.yaml)保存为 `docker-compose.yaml`。在同一目录创建 `.env` 并替换密码占位符。密码至少 8 位，包含大小写字母和数字，且不能包含用户名。模板默认使用 amd64 镜像。

```dotenv
INITIAL_ADMIN_USERNAME=admin
INITIAL_ADMIN_PASSWORD='替换为实际密码'
# arm64 主机取消下一行注释
# TIBRIDGE_IMAGE=registry.cn-hangzhou.aliyuncs.com/tibridge/tibridge-ce:v1.1.0-arm64
```

```sh
chmod 600 .env
docker compose config -q &&
  docker compose up -d &&
  docker compose ps
```

SQLite 元数据库和任务状态默认保存在 `./data`。可通过 `.env` 中的 `DATA_DIR` 指定持久化目录，通过 `WEB_HOST` 和 `WEB_PORT` 调整监听地址和端口。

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
