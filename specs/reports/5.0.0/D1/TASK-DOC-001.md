# TASK-DOC-001 · 首页与历史迁移

TR-DOC-001 / TDS-DOC-001 / AC-TR-DOC-001-01 / TC-DOC-001

实现提交 `5400492d6fe7b431ba5470423f88171d4b451751`，最终复核 `d0671d8b2c7e0480e84baabec5e5eca072e3612c`。运行 `python3.11 -B -m unittest discover dev/compat`、`python3.11 -B dev/docs/check.py` 与 `python3.11 -B -m unittest discover dev/docs`。

预期为首页导航到当前版本，历史声明和回放不变。不保留旧版用户入口。

兼容声明前后均为 66 对，10 条 SQL 与预期逐项不变。兼容测试 5 项通过，旧入口已移除。

[本地报告](README.md) · [未验证环境与风险](known-limitations.md)。保留既有发行身份，远端验证独立执行。
