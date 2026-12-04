<!-- Copyright 2026 TenSafe, Inc. -->

# PostgreSQL → MySQL 短时断连与 TLS

用例复用普通表的本地 Compose 实验和提交边界夹具。需要 Python 3.11+、OpenSSL 1.1.1+ 以及已启动 PostgreSQL 和 MySQL 的独立实验项目。测试只使用合成表，在 PostgreSQL 实验容器写入临时证书并开启 TLS。

```sh
python3 tests/ce/ordinary-tables/pg_mysql_network_tls.py \
  --binary bin/ce/cdc-source \
  --project YOUR_TEST_COMPOSE_PROJECT \
  --password-file /private/path/to/lab.pwd \
  --results /private/path/to/new-test-results
```

PostgreSQL 复制连接使用 `verify-full` 和 `PGSSLROOTCERT`。从服务端 `pg_stat_replication` 和 `pg_stat_ssl` 检查实际 TLS 版本和密码套件。普通表核对命令使用独立 CA 签发的错误信任根及错误主机名尝试连接，两者都需要以明确的证书错误退出。

断连阶段关闭 applier 的既有 MySQL 连接并拒绝新会话。PostgreSQL 在这期间正常提交合成的更新、删除和插入。独立 MySQL 查询确认目标记录和检查点都停留在基线。恢复网络后，要求同一个 applier 进程追平，记录恢复前后的宿主机 PID。检查点须落在断连期间合成事务的源端提交 WAL 范围内，然后再次独立核对源表与目标表。

结果目录有候选 SHA-256、连接验证结果、断连前后数据和检查点。复制证据时仅带结果 JSON 和核对日志，实验私钥及数据库密码留在本机。这里验证 PostgreSQL 源端 TLS 及 MySQL 目标会话短时中断，目标 TLS 和其他库对另行验收。
