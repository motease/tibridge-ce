# TiBridge CE

TiBridge CE 是 TiBridge DTS 的开源版，用于在 MySQL、Oracle、SQL Server、PostgreSQL 和 TiDB 数据库之间的结构迁移、全量数据并持续进行持续的增量同步。它支持表名和字段映射，可按映射创建目标表，先全量复制已有数据，再从对应位点接续同步新增、修改和删除，也支持只做一次全量迁移。用户可以在 Web 管理界面配置任务、查看每张表的进度、恢复中断的任务，并核对和修复两端的数据差异。

[项目特点](#项目特点) · [快速开始](#快速开始) · [第一条同步任务](#第一条同步任务) · [数据库兼容性](#数据库兼容性) · [从源码构建](#从源码构建)

## 项目特点
- **支持异构数据库之前的相互迁移。** 支持MySQL、Oracle、SQL Server、PostgreSQL 和 TiDB的数据之间的互相迁移，并且都支持表结构、全量、增量数据迁移。其中表结构包含字段、索引、主键、自增、注释和默认值等之间互相迁移。

- **全量复制时，源库可以继续写入。** 以 PostgreSQL 为例，引擎在同一个快照里读取选中的表，逻辑复制槽保留后续变更。全量完成后，任务从对应的 WAL 位点接着读。如果只是一次性搬表，可以选择“全量同步”，所选表复制完成后任务就结束。

- **源表和目标表可以有不同的名字。** 例如从 MySQL 同步到 TiDB，可以把源表 `orders` 写入目标表 `sales_orders`，也可以指定列名映射。目标表已由 DBA 建好时，引擎在写入前检查列和键。选择自动建表时，则按映射准备目标表，并读回实际结构做校验。

- **全量读取速度按任务设置。** 业务高峰期可以降低复制速度，让引擎在批次之间留出间隔。MySQL、TiDB、PostgreSQL、Oracle 和 SQL Server 源都可以在 Web 任务里选择 1、2、4 或 8 路全量读取，默认 1 路。比如迁移一批 TiDB 表时，选 4 路就能同时复制最多 4 张表。

- **中断后从检查点恢复。** 外部源任务根据目标端已确认写入的事务保存位点。保留原任务的映射、检查点和对应的源日志，就可以从该位点接续。重启后，会逐项检查那笔事务的插入、更新和删除。

- **进度可以看到每张表。** 任务详情分别显示目标结构准备、全量复制和增量写入。空表复制完成也会计入已完成表数。如果几张表在准备结构时出错，可以按表查看原因，定位是哪张表、哪个字段需要调整。

- **发现差异后，按原范围修复。** 可以只选一张表做核对。Web 会记住这次选中的表和过滤条件，确认有差异后，修复沿用同一范围。普通表示例在目标库故意删掉一行、改错一行，再依次执行核对、修复和复检。

## 快速开始
### 1. 使用安装包部署

Linux 安装包里有同步引擎、Web 服务和前端页面。下面以 `v1.0.0` 的 amd64 包为例，需要一台使用 systemd 的 Linux 主机。如果手头是源码，可以先按[构建说明](#从源码构建)生成安装包。

把安装包和同名 `.sha256` 文件放在同一目录，先校验再解压。

```sh
pkg=tibridge-v1.0.0-linux-amd64.tar.gz
sha256sum -c "$pkg.sha256" &&
  tar -xzf "$pkg" &&
  cd "${pkg%.tar.gz}"
```

打开 `tibridge.conf`，填写首次登录使用的 `INITIAL_ADMIN_USERNAME` 和 `INITIAL_ADMIN_PASSWORD`。默认使用 SQLite，元数据库位于 `/opt/tibridge-ce/data/metadata.db`。需要使用已有的 MySQL 或 PostgreSQL 实例时，在同一文件里配置连接。具体参数见[安装与升级说明](deploy/package/README.md)。

```sh
chmod 600 tibridge.conf
sudo ./install.sh
curl -fsS http://127.0.0.1:8080/api/ready
```

返回的 `status` 和 `ticdc` 都是 `ready` 时，在本机浏览器打开 `http://127.0.0.1:8080`，用刚才配置的账号登录。

### 2. 使用docker快速开始
直接获取[docker-compose.yaml](deploy/docker/docker-compose.yaml)和[.env.example](deploy/docker/.env.example)文件. 把.env.example文件修改为.env，并修改里面的参数。
```sh
# 拉取镜像并启动，端口默认为18080
docker compose -f docker-compose.yaml up -d
# 查看镜像状态为 up 
docker ps -a
```
查看docker `status` 为 up 时，在本机浏览器打开 `http://127.0.0.1:18080`，用在.env中配置的账号和密码登录。


## 第一条同步任务

下面用一张有主键的 MySQL 表做例子。准备一张测试表和一个 TiDB 目标库，确认源库使用 InnoDB、已开启 binlog，且 `binlog_format=ROW`、`binlog_row_image=FULL`。

1. 打开**连接管理** 分别配置MySQL和TiDB的连接信息。
2. 打开 **数据同步 → 同步任务 → 新建同步任务**，在源库一栏选 **MySQL**。可以复用保存过的连接，也可以临时填写。选择 **日志 CDC**，任务会在全量复制后继续读取 binlog。
2. 在目标库一栏选 **TiDB**。目标表已建好时，选 **使用已有表**，确认列类型和主键与映射相符。目标表尚未创建时，可以选 **TiCDC 自动建表**。
3. 在 **对象与确认** 勾选测试表，核对目标库名、表名和字段映射，点击 **创建同步任务**。新任务会停在“已停止”，手动启动后才开始检查权限、准备目标表和复制数据。
4. 在任务进度中确认全量已完成，再向源表写入一条带新主键的记录，到目标表按主键查询。要做整表核对，先暂停测试表上的写入，等目标追平后再发起核对。如需修复，先确认以源端数据为准，修复后再核对一次。

## 系统截图
![img.png](docs/images/connection-img-1.png)
![img.png](docs/images/sync-img-1.png)
![img.png](docs/images/sync-img-2.png)
![img.png](docs/images/sync-img-3.png)
![img.png](docs/images/sync-img-4.png)
![img.png](docs/images/monitor-img-1.png)
![img.png](docs/images/validation-img-1.png)
![img.png](docs/images/validation-img-2.png)
![img.png](docs/images/validation-img-3.png)
![img.png](docs/images/validation-img-4.png)


## 从源码构建

在工程根目录使用 `make build` 构建。需要 `engine/go.mod` 指定的 Go 工具链（当前为 1.26.8）、GNU Make、Node.js 20 和 npm。macOS 编译引擎还需要 C 编译器。

```sh
make build
make test
```

只测试一个组件时，在同一目录运行 `make test-engine` 或 `make test-web`。

只使用命令行时，执行 `make engine` 即可。两个引擎程序 `cdc` 和 `cdc-source` 位于 `engine/bin/ce/`，部署时放在同一目录。同步和核对各有一组参数，可按源库查看帮助。

```sh
./engine/bin/ce/cdc source mysql sync --help
./engine/bin/ce/cdc source mysql sync-cmp --help
```

单独构建管理端用 `make web`。要在 Linux 本机联调，先构建两个组件，再从工程根目录启动 Web。

```sh
DBNGINX_WEB_TICDC_BINARY="$PWD/engine/bin/ce/cdc" \
DBNGINX_WEB_TICDC_DATA_DIR="$PWD/web/backend/ticdc-data" \
./web/dist/tibridge-web -ui-dir "$PWD/web/frontend/dist"
```

这种启动方式默认使用内存保存管理账号和平台设置，供本机试用。登录方式与持久化配置见 [Web 说明](web/README.md)。

在目标架构的 Linux 主机上执行 `make package`，会在 `dist/` 生成 `.tar.gz` 安装包及 SHA-256 校验文件，支持 amd64 和 arm64。版本号来自 [VERSION](VERSION)，也可以用 `make package PACKAGE_VERSION=v1.0.1` 指定本次打包版本。

### Docker Compose 部署

在目标架构的 Linux 主机运行 `make docker-image`，镜像包含 Web 和两个 Engine 程序。将 [docker-compose.yaml](deploy/docker/docker-compose.yaml) 放到部署目录，在同一目录创建权限为 `600` 的 `.env`。首次启动需设置管理员密码。

```dotenv
INITIAL_ADMIN_USERNAME=admin
INITIAL_ADMIN_PASSWORD='替换为至少8位且含大小写字母和数字的密码'
WEB_HOST=127.0.0.1
WEB_PORT=8080
DATA_DIR=/srv/tibridge/data
```

```sh
sudo install -d -m 700 -o 10001 -g 10001 /srv/tibridge/data
docker compose --env-file .env -f docker-compose.yaml up -d
docker compose --env-file .env -f docker-compose.yaml ps
```

默认从本机 `http://127.0.0.1:8080` 访问。需要局域网访问时，把 `WEB_HOST` 改为宿主机的局域网 IP。宿主机数据目录挂载到容器的 `/var/lib/tibridge`，其中 `metadata.db` 保存平台元数据，`engine/` 保存任务文件和日志。修改挂载路径时，将已有数据迁到新目录并保留 UID 10001 的读写权限。

使用外部元数据库时，在 `.env` 设置 `DB_DRIVER=mysql` 或 `pgsql`，并填写对应的 `DB_DSN`。Prometheus 地址使用 `PROMETHEUS_URL`。更换镜像标签可设置 `TIBRIDGE_IMAGE`，修改参数后再次执行 `up -d`。首次初始化完成后，在 Web 中修改管理员密码。

## 代码目录

| 目录 | 从这里看什么 |
| --- | --- |
| [engine/cmd/](engine/cmd/) | `cdc` 和 `cdc-source` 两个命令入口 |
| [engine/pkg/externalsource/](engine/pkg/externalsource/) | 普通表快照、日志采集、映射和核对 |
| [engine/pkg/sink/sqltarget/](engine/pkg/sink/sqltarget/) | 关系型目标库写入和各数据库的 SQL 方言 |
| [web/backend/](web/backend/) | Go 管理服务、任务启停、运行状态和管理 API |
| [web/frontend/](web/frontend/) | Vue 管理界面和前端测试 |
| [deploy/](deploy/) | Linux 安装包、systemd 安装与卸载、Docker 镜像和 Compose 配置 |

## 贡献支持
- 项目目标：让数据同步变得简单高效
- QQ群讨论: 163978436
- 欢迎大家提需求和建议

TiBridge CE 由 TenSafe 维护，引擎基于 PingCAP TiCDC 开发。项目采用 [Apache License 2.0](LICENSE)，商标使用见[商标政策](TRADEMARK.md)。上游及第三方署名见 [Engine NOTICE](engine/NOTICE) 和 [Web NOTICE](web/NOTICE)。
