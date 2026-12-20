# TASK-DOC-007 · 文档质量门禁

TR-DOC-007 / TDS-DOC-007 / AC-TR-DOC-007-01 / TC-DOC-007

实现提交 `08733aa49a0fffa29bda721cd017bef704c71f39`，最终复核 `d0671d8b2c7e0480e84baabec5e5eca072e3612c`。运行 `python3.11 -B dev/docs/check.py`、`python3.11 -B dev/docs/check.py` 与 `python3.11 -B -m unittest discover dev/docs`。

预期为检查链接、样例和生成一致性，执行相关矩阵。断链、漂移或敏感字面量阻断。

102 页、1036 条本地链接检查通过。断链、缺图、锚点、敏感值、重复键、漂移负例通过。工作流静态检查及计划测试通过。

[本地报告](README.md) · [未验证环境与风险](known-limitations.md)。保留既有发行身份，远端验证独立执行。
