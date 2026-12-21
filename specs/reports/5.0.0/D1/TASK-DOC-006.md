# TASK-DOC-006 · 可验证示例

TR-DOC-006 / TDS-DOC-006 / AC-TR-DOC-006-01 / TC-DOC-006

实现提交 `f2d77d49009b8069e40f9eb8dc1ffed58313b3d9`，最终复核 `d0671d8b2c7e0480e84baabec5e5eca072e3612c`。运行 `python3.11 -B dev/cli/check.py BUNDLE`、`python3.11 -B dev/docs/check.py` 与 `python3.11 -B -m unittest discover dev/docs`。

预期为交付可复现数据、SQL、JSON、核对及清理步骤。外部场景未经执行不标通过。

85 条 SQL 四环境解析成功，两条本地输出逐值匹配。JDK 17 两条线的 H2 双入口各三行比对通过，提交异常负例通过。

[本地报告](README.md) · [未验证环境与风险](known-limitations.md)。保留既有发行身份，远端验证独立执行。
