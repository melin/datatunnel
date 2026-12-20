# TASK-DOC-002 · 构建与安装

TR-DOC-002 / TDS-DOC-002 / AC-TR-DOC-002-01 / TC-DOC-002

实现提交 `29e9d439fb3f08ec90359e85e0f8c16f9f5302e7`，最终复核 `d0671d8b2c7e0480e84baabec5e5eca072e3612c`。运行 `bash dev/release/build.sh LINE OUT CACHE -s MIRROR_SETTINGS -o`、`python3.11 -B dev/docs/check.py` 与 `python3.11 -B -m unittest discover dev/docs`。

预期为可分线构建、校验并安装。禁止混用 Scala 包或宣称已发布。

两条线使用 JDK 17 清洁构建，校验、安装、诊断与离线演练均通过。无跨线混装。

[本地报告](README.md) · [未验证环境与风险](known-limitations.md)。保留既有发行身份，远端验证独立执行。
