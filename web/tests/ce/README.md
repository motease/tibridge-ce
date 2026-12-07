# Web CE 连接 Engine 的普通表冒烟

按[工程构建说明](../../../README.zh.md)构建 Web 与 Engine 二进制，或使用同一候选的运行包。用例需 Linux、Python 3.11+、可连接 MySQL 8.4 的本机 `mysql` 客户端、procps 提供的 `ps` 与可读的 `/proc`。

在隔离宿主上运行 Engine `tests/ce/ordinary-tables/compose.yaml` 的 MySQL 与 TiDB 服务，启用 `tidb` profile 并等待两端可查询。TiDB 夹具使用无密码 root，MySQL 读取专用 Compose 项目的 `CE_LAB_PASSWORD`。在权限为 0700 的 `$lab` 保存 MySQL 实验密码至 `password`，并保存空 Web 实例的内置管理员密码 `admin123` 至 `admin-password`。两份密码文件权限使用 0600。脚本读取密码登录空 Web 实例，进程使用临时回环端口并关闭验证码以运行生命周期用例。

```bash
DBNGINX_WEB_DB_DRIVER= DBNGINX_WEB_DB_DSN= \
python3 -B tests/ce/mysql_tidb_smoke.py \
  --web dist/tibridge-web --engine-dir ../engine/bin/ce \
  --mysql-port "$mysql_port" --tidb-port "$tidb_port" \
  --password-file "$lab/password" --admin-password-file "$lab/admin-password" \
  --results "$lab/web-run"
```

以工程的 `web/` 为当前目录。运行包试装时，将例中的 Web 二进制和 Engine 目录参数改为同版归档实际解出的路径。MySQL 与 TiDB 端口由各自服务的 `docker compose port mysql 3306` 和 `docker compose port tidb 4000` 返回。脚本创建随机合成表，通过 Web 登录并创建普通表任务。使用现有 Engine 实际执行初始化、增删改、暂停后重启追平和基础修复，最后从两库逐行复核。结果记录制品 SHA-256。测试目录保留任务配置和原始日志，提交证据仅使用 `result.json` 及脱敏核对输出。
