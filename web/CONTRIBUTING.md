# 参与 TiBridge Web CE 开发

安装[根目录构建说明](../README.zh.md)中的 Go 和 Node 工具链，在工程根目录执行 `make web` 和 `make test-web`。实库联测使用已记录匹配版本的 `cdc` 与 `cdc-source`。[Web 普通表夹具](tests/ce/README.md)

修改任务、连接、认证或持久状态时，验证普通表路径和读取既有数据。需要分版装配时保留两版的共用实现及适用测试。提交行为变化、实际命令和脱敏结果。

提交 PR 到 `main`，关联 Issue，说明影响、测试结果和兼容性。评审关注鉴权、任务状态、历史数据兼容以及与 Engine 的配对；合入前须通过 **Web CE cold public build** 工作流。首发不接受将企业版专用编排、relay 或治理写入引入 CE 的 PR；有疑问先开 Issue。可从 `good first issue` 标记的问题开始。

公开 Issue 请提供已配对的 Engine 和 Web 版本、运行环境、最小复现和预期／实际结果。信息不足会标记 `needs-info` 并按模板追问；14 天无补充可关闭，补齐后可请求重开。不承诺响应时间。涉及凭据、授权或潜在数据正确性安全问题请先参阅 [SECURITY.md](../SECURITY.md)。参与协作须遵守 [行为准则](../CODE_OF_CONDUCT.md)。

TenSafe 新增的自有文件使用 `Copyright 2026 TenSafe, Inc.`。已有第三方版权和许可声明按原来源保留。[开源许可](../LICENSE)
