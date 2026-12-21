---
schemaVersion: '1.0'
id: TASK-DOC-009
type: task
title: 五分钟用户入口
domain: DOC
revision: 1
targetVersion: 5.0.0
status: IN_REVIEW
size: M
requirements:
- TR-DOC-009
designs:
- TDS-DOC-009
criteria:
- AC-TR-DOC-009-01
dependsOn:
- TASK-CLI-008
workPackage: D2.9
milestone: D2
components:
- README.md
- docs
- examples
- dev/docs
verification:
- end-to-end
---

# TASK-DOC-009 · 五分钟用户入口

## D2-A 交付

README 仅保留先决条件与首跑链接。按运行线展示校验、解压、设置环境、doctor、SQL 与预期输出。贡献者审计单列。以可提取命令块驱动回放，避免另写一套测试命令。

## 回归

- A18 首次使用。仅照 README 和入门页逐步执行并计时。预期五分钟内得到示例结果，不需要 Python、研发工具或源码，下载时间另记。
