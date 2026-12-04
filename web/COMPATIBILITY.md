# Web CE 实测范围

使用发行清单指定的 Engine 配对。Web 管理任务的目标端限定为 TiDB。第 22 份候选已用 Linux ARM64 制品及 Web 管理 API 验证以下库对的普通表任务创建、全量接续增删改、暂停恢复、核对和基础修复。页面的非作者试装单独登记，正式支持范围以发行公告为准。

| 源端实测版本 | 目标端实测版本 |
| --- | --- |
| Oracle Free 23.26.3.0.0 | TiDB 8.5.8 |
| MySQL 8.4.13 | TiDB 8.5.8 |
| SQL Server 2022 Developer `16.0.4255.1` | TiDB 8.5.8 |
| PostgreSQL 16.16 | TiDB 8.5.8 |

保留历史任务目录和持久化元数据库备份，再切换版本。普通任务保持源日志保留窗口与兼容的目标结构。PostgreSQL → MySQL 自助样例和 TiDB → MySQL、PostgreSQL、Oracle、SQL Server 使用 Engine CLI，对应版本见 Engine 兼容文档。

[构建和启动](README.md) · [管理实库复验](tests/ce/README.md) · [源码边界](SOURCE-REVIEW.md)
