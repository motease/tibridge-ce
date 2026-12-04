<!-- Copyright 2026 TenSafe, Inc. -->

# 发行记录

## v1.0

- 独立 Engine 源码构建原生 `cdc` 与外部源 `cdc-source`，包含普通表全量、日志接续、持久位点、核对和基础修复。
- 首发推广主线为 Oracle、MySQL、SQL Server、PostgreSQL → TiDB。第 22 份同版验收还覆盖 PostgreSQL → MySQL 自助样例，以及 TiDB → MySQL、PostgreSQL、Oracle、SQL Server 四条原生源端路线。正式支持范围以发行公告为准。[库对和版本](COMPATIBILITY.md)
- 从旧版本切换前备份配置与持久进度。核对日志连续性、库对公布的版本和位点格式后再恢复。原生 TiDB 源先用固定 TSO 初始化目标，再使用与全量一致的表集启动增量任务。[普通表复验](tests/ce/ordinary-tables/README.md) · [原生源复验](tests/ce/tidb-source/README.md)
