# TASK-DOC-003 · 作业与语法手册

TR-DOC-003 / TDS-DOC-003 / AC-TR-DOC-003-01 / TC-DOC-003

实现提交 `626289a2535b9bbacbca9daf4de107b0cdd0ac0f`，最终复核 `d0671d8b2c7e0480e84baabec5e5eca072e3612c`。运行 `bash dev/docs/run.sh BUNDLE`、`python3.11 -B dev/docs/check.py` 与 `python3.11 -B -m unittest discover dev/docs`。

预期为分开说明两类 SQL、JSON、CLI 和 SDK。不能把预检当作执行。

检查用户指南与命令页，四环境解析及自包含查询通过。已记录 CTE 限制，未将集群部署列为已验证。

[本地报告](README.md) · [未验证环境与风险](known-limitations.md)。保留既有发行身份，远端验证独立执行。
