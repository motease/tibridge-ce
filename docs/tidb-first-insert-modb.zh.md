# 用 TiBridge CE 迁到 TiDB，我多试了一条不带 ID 的 INSERT

## 摘要

用 TiBridge CE 在 TiDB 上自动建表，先写入 ID 501，再省略主键插一行。三张表拿到 502，一张拿到 2003。我又换了张 MySQL 表，调高自增起点，看看 TiDB 里的原表能不能接着用。

## 标签

TiDB、TiBridge CE、数据库迁移、自增主键、表结构迁移
