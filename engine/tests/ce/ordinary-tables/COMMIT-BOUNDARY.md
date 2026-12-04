<!-- Copyright 2026 TenSafe, Inc. -->

# PostgreSQL → MySQL 提交边界检验

该用例在 `tests/ce/ordinary-tables/compose.yaml` 定义的本地隔离数据库上运行。它使用现有 CE 发行候选二进制，测试夹具仅使用合成数据。需要 Python 3.11+。每次运行使用独立的 Compose 项目名和结果目录，并使用该实验项目创建时的 `CE_LAB_PASSWORD` 文件。

在 Engine CE 仓库运行：

```sh
python3 tests/ce/ordinary-tables/commit_boundary.py \
  --binary bin/ce/cdc-source \
  --project YOUR_TEST_COMPOSE_PROJECT \
  --password-file /private/path/to/lab.pwd \
  --results /private/path/to/new-test-results
```

用例先全量复制带主键的行并等待增量更新和检查点。下一条 PostgreSQL 事务同时执行 UPDATE、DELETE 和 INSERT。仅候选进程到本地 MySQL 的连接经过守门器，数据库核验走独立连接。守门器只对含合成标记的事务操作，在两个阶段分别强制退出 applier：

1. MySQL 客户端发出 COMMIT 后，守门器在将其转发给服务端前阻塞。确认三项写入均不可见，检查点仍是基线。进程被 SIGKILL 后断开被拦的连接，重启后验证三项写入和检查点。
2. MySQL 服务端返回 COMMIT OK 后，守门器在将其转发给客户端前阻塞。确认三项写入均已经可见，检查点仍是基线。进程被 SIGKILL 后从原检查点重启，验证最终数据一致以及检查点前进。

两个场景分别独立运行普通表核对工具。`result.json` 包含二进制 SHA-256、数据库版本、强杀点、数据和检查点观测。代理只适用于无 TLS 的本机实验库，把多语句批处理与预编译缓存关闭以便独立观测 COMMIT。该证据覆盖这条路线的独立 COMMIT 模式。多语句传输、其他路线以及带外业务副作用还需各自检验。
