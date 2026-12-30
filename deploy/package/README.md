# TiBridge CE Linux 安装包

Linux 安装包采用 `.tar.gz` 格式。安装机需要 systemd、bash、Python 3.6+、procps、coreutils、useradd、tar、gzip 和 root 权限。每台主机使用一个 tibridge-ce.service 实例。

## 安装

在安装包和同名 `.sha256` 所在目录校验并解压。下面以 v1.2.0 的 Linux x86_64（amd64）包为例。在 aarch64（arm64）主机上，请将第一行改为 `pkg=tibridge-v1.2.0-linux-arm64.tar.gz`。

```sh
pkg=tibridge-v1.2.0-linux-amd64.tar.gz
sha256sum -c "$pkg.sha256" &&
  tar -xzf "$pkg" &&
  cd "${pkg%.tar.gz}"
```

编辑 `tibridge.conf` 后安装并检查服务状态。

```sh
chmod 600 tibridge.conf
sudo ./install.sh
systemctl is-enabled tibridge-ce.service
systemctl status tibridge-ce.service --no-pager
```

默认监听 127.0.0.1:8080，SQLite 和同步任务状态保存在 /opt/tibridge-ce/data。首次在本机使用配置的管理员用户名和密码登录。若已有反向代理或 systemd socket 转发，对外端口在转发层配置。可通过 /api/health 和 /api/ready 检查服务。服务使用独立系统账号 tibridge-ce。

首次初始化元数据库及服务就绪检查最多等待约 120 秒。安装器按服务账号设置运行文件的读取和执行权限，支持使用 `umask 077` 安装。安装目录及上级目录仍需允许服务账号进入。数据目录权限为 0700，安装后配置文件权限为 0640。

## 配置

| 配置项 | 作用 |
|---|---|
| INSTALL_DIR | 程序、配置和当前版本所在目录，父目录由 root 管理 |
| DATA_DIR | 持久化目录，默认 INSTALL_DIR/data。外置时使用独立路径，确保服务账号可以穿过父目录 |
| WEB_HOST、WEB_PORT | Web 监听 IP 和端口，支持 IPv4、IPv6 |
| INITIAL_ADMIN_USERNAME、INITIAL_ADMIN_PASSWORD | 首次创建 Web 管理员的用户名和密码。模板默认为 `admin` / `admin123`，首次部署前请替换密码 |
| DISABLE_CAPTCHA | 默认 false，沿用 Web 验证码设置；true 供本机开发关闭验证码 |
| DB_DRIVER | Web 元数据库类型。默认 sqlite 使用 DATA_DIR/metadata.db，也可选择 mysql 或 pgsql |
| DB_HOST、DB_PORT | 外部元数据库的主机和端口。端口留空时，MySQL 使用 3306，PostgreSQL 使用 5432 |
| DB_NAME、DB_SCHEMA | DB_NAME 为数据库名。MySQL 也可用 DB_SCHEMA 填库名。PostgreSQL 的 DB_SCHEMA 是库内的 schema，可留空沿用账号的搜索路径 |
| DB_USER、DB_PASSWORD | 服务账号和原始密码。密码中的 @、/、#、=、空格等字符可直接填写 |
| DB_SSLMODE | PostgreSQL 的 TLS 模式，默认 require。可选 disable、verify-ca、verify-full |
| PROMETHEUS_URL | 平台监控和同步任务共用的 Prometheus 基础地址，如 http://prometheus.example.com:9090。前端通过 Web API 读取指标，无需另配地址 |
| PROMETHEUS_JOB | 可选的逻辑 job 名称，可留空 |

管理员用户名支持最多 96 个英文字母、数字、点、下划线和连字符，登录时忽略大小写。自定义密码至少 8 位，含大小写字母和数字，遵循后台弱密码检查，不能包含用户名。密码按原文填写。

这两个参数仅在元数据库首次创建管理员时生效。升级、重启或修改配置后，继续使用元数据库中保存的账号和密码。后续改密请登录 Web 的「系统配置」。沿用旧配置首次安装时，默认账号为 `admin`，默认密码为 `admin123`。

使用外部元数据库时，先创建数据库，并给服务账号授予元数据表的创建、迁移和读写权限。在 `tibridge.conf` 中修改已有配置行，示例中的主机、库名和账号按实际部署替换。

**MySQL**

```ini
DB_DRIVER=mysql
DB_HOST=mysql.example.com
DB_PORT=3306
DB_NAME=tibridge_meta
DB_USER=tibridge_user
DB_PASSWORD=CHANGE_ME
```

**PostgreSQL**

```ini
DB_DRIVER=pgsql
DB_HOST=pg.example.com
DB_PORT=5432
DB_NAME=tibridge_meta
DB_SCHEMA=public
DB_USER=tibridge_user
DB_PASSWORD=CHANGE_ME
DB_SSLMODE=require
```

PostgreSQL 示例通过 TLS 连接，在 `tibridge_meta.public` 中创建元数据表。指定自定义 schema 时先创建它，并给服务账号授予该 schema 的 USAGE 和 CREATE 权限。升级时选择原有元数据表所在的库和 schema。

旧安装可继续使用原 `DB_DSN`，包括自定义 SQLite 路径及驱动参数。要改用分项配置，请清空旧 `DB_DSN`，再填写各项。

新安装只需填写 `PROMETHEUS_URL`。升级时，旧配置中非空的 `TICDC_PROMETHEUS_URL` 仍作为任务监控的单独地址；删除旧项或留空即可使用公共地址。若曾在运行监控页面保存过地址（包括手动关闭），已有的 `DATA_DIR/engine/metrics.json` 设置优先于部署默认值。

配置采用 UTF-8 的 KEY=值，每行一项。安装程序按字面读取，DSN 可含等号、空格、井号、美元符号。解压目录的配置也可能包含密码，应限制访问。已安装配置保存在 INSTALL_DIR/tibridge.conf。

全量速度、源端读取并行数、预检预算和数据库专用采集选项继续在任务中设置。五种源库的 Web 任务均可选择 1、2、4 或 8 路全量读取。旧任务未配置时按 1 路运行。安装包不覆盖已有任务策略。

## 版本升级

以下步骤适用于通过 `install.sh` 安装的实例。示例安装目录为 `/opt/tibridge-ce`，自定义安装时请换成原安装目录。

1. 在 Web 页面暂停运行中的同步任务，确认已暂停。备份原安装目录下的 `tibridge.conf`、`DATA_DIR` 中的任务状态和元数据库。SQLite 应使用一致性备份，MySQL 或 PostgreSQL 使用对应数据库的备份工具。
2. 在存放新版安装包和同名 `.sha256` 的目录执行以下命令。将第一行换成实际包名，校验成功后会解压到独立的临时目录并进入新版目录。

   ```sh
   pkg=tibridge-v1.2.0-linux-amd64.tar.gz
   upgrade_dir=$(mktemp -d) &&
     sha256sum -c "$pkg.sha256" &&
     tar -xzf "$pkg" -C "$upgrade_dir" &&
     cd "$upgrade_dir/${pkg%.tar.gz}"
   ```

3. 从新版目录调用安装脚本，传入**原安装配置的绝对路径**。脚本按此文件沿用安装目录、数据目录、监听端口和元数据库。省略参数会使用新包内的配置模板。

   ```sh
   sudo ./install.sh /opt/tibridge-ce/tibridge.conf
   ```

4. 脚本切换 Web、Engine 和前端文件，重启服务并执行就绪检查。看到“TiBridge CE 已启动”后，用原地址登录，核对任务和检查点，再恢复同步。若新版启动检查失败，脚本会尝试恢复原程序和配置。涉及元数据库迁移时，数据库回退需使用升级前的备份。

## 修改配置后重启

1. 在 Web 页面暂停运行中的同步任务。编辑**安装目录中的配置文件**。服务启动时从该文件读取端口、元数据库连接和监控地址等参数。

   ```sh
   sudoedit /opt/tibridge-ce/tibridge.conf
   ```

2. 保存后重启服务并查看状态。只修改 `tibridge.conf` 时，执行以下命令即可。

   ```sh
   sudo systemctl restart tibridge-ce.service
   systemctl status tibridge-ce.service --no-pager
   ```

3. 确认状态为 `active (running)`，再访问配置地址的 `/api/ready`，确认 `status` 与 `ticdc` 均为 `ready`。若修改了端口，使用新端口访问。若修改了元数据库连接，在页面确认原任务可见后恢复同步。

## 查看日志

查看 TiBridge 服务最近 50 行日志，排查启动、端口或元数据库连接问题。

```sh
sudo journalctl -u tibridge-ce.service -n 50 --no-pager
```

实时跟踪日志可在另一个终端执行以下命令，再进行重启或恢复任务。按 `Ctrl+C` 退出查看。

```sh
sudo journalctl -u tibridge-ce.service -f
```

单个同步任务的执行进度和错误详情可在 Web 的任务详情页查看「运行日志」。

## 卸载

执行安装目录中的 `sudo /opt/tibridge-ce/uninstall.sh`（自定义安装时替换路径），或在解压目录执行 `sudo ./uninstall.sh /原安装目录/tibridge.conf`，即可停止服务、关闭自启、移除受管理的程序。持久化目录、配置和外部数据库保留。重装时沿用相同的目录和数据库连接。已有手工部署与其他同名服务需要单独安排迁移。

## 从源码打包

在 tibridge-ce 工程根目录构建。构建机使用目标 Linux 架构、`engine/go.mod` 指定的 Go 工具链、Node.js 20、npm、make、tar、gzip 和 GNU coreutils。

在工程根目录的 `VERSION` 文件中填写发布版本号，当前为 `v1.2.0`。执行 `make package` 使用此版本，也可用 `make package PACKAGE_VERSION=v1.2.1` 临时指定本次版本。支持 `v1.2.0-rc.1` 形式的预发布版本。

安装包命名为 `{product}-{version}-{os}-{arch}.{ext}`。Linux amd64 的当前产物为 `dist/tibridge-v1.2.0-linux-amd64.tar.gz` 和同名 `.sha256` 文件。在 Linux arm64 主机上构建时，架构字段为 `arm64`。解压后的顶层目录与去掉 `.tar.gz` 的包名一致。

默认读取工程内的 `engine/`，可用 `ENGINE_DIR` 覆盖引擎目录、`OUTPUT_DIR` 覆盖输出目录。直接从源码打包时，包内 `BUILD` 的 `ENGINE_REVISION` 和 `WEB_REVISION` 均为 `source`。如需标记确切来源，可传入 `SOURCE_REVISION` 指定完整的 40 位提交号，也可分别指定原有的两个版本字段。包内同时记录产品名、发布版本、操作系统和架构，Web 的 `/api/health` 返回同一发布版本。`SHA256SUMS` 记录程序、脚本、静态资源和许可证摘要。可编辑的 `tibridge.conf` 独立于文件摘要。
