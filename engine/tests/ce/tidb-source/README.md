<!-- Copyright 2026 TenSafe, Inc. -->

# TiDB → MySQL 普通表源端冒烟

此用例在真实 PD、TiKV、TiDB 8.5.8 三个组件上验证原生 changefeed。源端以同一个 TSO 导出历史快照和启动增量。准备 Python 3.11+、MySQL 客户端和 Docker Compose。回环端口 42379、42160、44000 和 48300 需可用。源码试装使用 `make -C .. ce_engine`（在 `engine/` 下执行） 制作同一源码的 `cdc` 和 `cdc-source`，将 `CE_NATIVE_BIN_DIR` 指向 `"$PWD/bin/ce"`。运行包试装将该变量设为同版归档解出的 `bin` 绝对路径。原生程序需要构建时带 TiCDC 协议版本。

从 Engine 根目录启动源和独立 MySQL 接收容器。脚本只创建随机名称的合成数据库和 changefeed。`results`目录保存私有日志。

```bash
: "${CE_NATIVE_BIN_DIR:?请先指定含同版 cdc 和 cdc-source 的目录}"
lab=$(mktemp -d)
chmod 700 "$lab"
openssl rand -hex 24 > "$lab/password"
chmod 600 "$lab/password"
export CE_LAB_PASSWORD="$(cat "$lab/password")"
project="tibridge-ce-native-$(openssl rand -hex 8)"
source=tests/ce/tidb-source
target=tests/ce/ordinary-tables
docker compose -p "$project-source" -f "$source/compose.yaml" up -d
docker compose -p "$project-target" -f "$target/compose.yaml" up -d mysql
# 等待 MySQL 初始化，以及 PD、TiKV 与 TiDB 就绪
until docker compose -p "$project-target" -f "$target/compose.yaml" exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -NB -e "SELECT 1"' >/dev/null 2>&1; do sleep 2; done
until mysql --protocol=tcp -h127.0.0.1 -P44000 -uroot --connect-timeout=3 -NB -e 'SELECT 1' >/dev/null 2>&1; do sleep 2; done
mysql_address=$(docker compose -p "$project-target" -f "$target/compose.yaml" port mysql 3306)
python3 -B "$source/smoke.py" --cdc "$CE_NATIVE_BIN_DIR/cdc" --cdc-source "$CE_NATIVE_BIN_DIR/cdc-source" --mysql-port "${mysql_address##*:}" --password-file "$lab/password" --results "$lab/result"
docker compose -p "$project-source" -f "$source/compose.yaml" down -v
docker compose -p "$project-target" -f "$target/compose.yaml" down -v
unset CE_LAB_PASSWORD
```

脚本从已读取源表的事务取得 `@@tidb_current_ts`。随后源端提交增删改，再用 `@@tidb_snapshot` 读切点前的数据并装载，创建 changefeed 时传入同一 `start_ts`。在确认目标变更和 `checkpoint_ts` 前进后向测试进程发 SIGKILL。停机期间插入一行，用相同集群 ID 重启，要求目标追平且 checkpoint 再次前进。最后停止变更与复制，从 TiDB 用 SQL 读取并核对 MySQL 的实际记录，制造差异、修复并复验。

此用例使用合成小表，存量装载为脚本内 SQL。生产全量装载工具、GC 保留窗口、类型覆盖和精确提交边界需要适用的发行验收。
