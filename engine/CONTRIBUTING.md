# 参与 TiBridge Engine CE 开发

<!-- Copyright 2026 TenSafe, Inc. -->

从[根目录构建说明](../README.zh.md)安装 `engine/go.mod` 指定的工具链。在工程根目录执行 `make engine` 构建、`make test-engine` 运行定向测试；Linux ARM64 的干净检出可执行 `bash engine/scripts/ce-ci.sh`。

提交改动时注明普通表入口、数据库版本及源目标。检查快照与日志的交接、持久位点推进以及失败恢复。实库用合成数据，附独立比较结果。涉及原生 TiCDC 共用路径时，覆盖对应的原生入口。

提交 PR 到 `main`，关联 Issue，说明影响、测试结果和兼容性。评审关注数据正确性、恢复语义和原生 TiCDC 兼容性；合入前须通过 **CE Engine build and tests** 工作流。首发不接受将双向实时同步、专用 relay 或企业版专用实现引入 CE 的 PR；有疑问先开 Issue。可从 `good first issue` 标记的问题开始。

公开 Issue 请提供版本、库对、运行环境、最小复现和预期／实际结果。信息不足会标记 `needs-info` 并按模板追问；14 天无补充可关闭，补齐后可请求重开。不承诺响应时间。涉及凭据、授权或潜在数据正确性安全问题请先参阅 [SECURITY.md](../SECURITY.md)。参与协作须遵守 [行为准则](../CODE_OF_CONDUCT.md)。

TenSafe 新增的自有文件使用 `Copyright 2026 TenSafe, Inc.`。沿用上游实现的文件保留原版权和许可声明，单独注明 TenSafe 的改动及来源。共用修复由 CE 维护，完整版本引用已验证的公共修订。
