# TASK-DOC-004 · 连接器指南

TR-DOC-004 / TDS-DOC-004 / AC-TR-DOC-004-01 / TC-DOC-004

实现提交 `75269696080578c3198e38b48d2e616465a0e010`，最终复核 `d0671d8b2c7e0480e84baabec5e5eca072e3612c`。运行 `bin/datatunnel plugins list`、`python3.11 -B dev/docs/check.py` 与 `python3.11 -B -m unittest discover dev/docs`。

预期为每个服务独立说明方向、选项、依赖、示例和风险。不将 SPI 当作认证。

38 个注册名称各有一页，按方向链接示例。飞书注册异常不提供执行示例。两线发现结果与固定快照一致。

[本地报告](README.md) · [未验证环境与风险](known-limitations.md)。保留既有发行身份，远端验证独立执行。
