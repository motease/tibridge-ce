# TiBridge CE 开源异构数据库迁移与同步平台

## 摘要

TiBridge CE 如何在全量复制期间跟上源库的持续写入？本文结合架构图和控制台截图，介绍 MySQL、Oracle、PostgreSQL、SQL Server 与 TiDB 的增量采集机制，说明同步中断后从哪里恢复，以及切换前如何按表核对并修复数据差异。

## 标签

TiBridge CE、TiDB、数据库迁移、数据同步、CDC
