---
schemaVersion: '1.0'
id: TASK-DOC-009
type: task
title: 五分钟用户入口
domain: DOC
revision: 1
targetVersion: 5.0.0
status: DONE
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
completion:
  commit: e72413cd6c5bef0e1f5c2d442fa5690a8ab758c0
  report: specs/reports/5.0.0/D2/TASK-DOC-009.md
  expected: 预期只使用匹配的外部 JDK、Spark 和标准包，五分钟内按 README 执行首跑。
  actual: 在 macOS 的 3.5.8 + JDK 11/17 分别耗时 21/10 秒，4.1.2 + JDK 17/21 分别耗时 11/20 秒。四次均得到 1 和 10.20。仅统计本机一次回放，排除下载，不作为性能基线。
---

# TASK-DOC-009 · 五分钟用户入口

## D2-A 交付

README 仅保留先决条件与首跑链接。按运行线展示校验、解压、设置环境、doctor、SQL 与预期输出。贡献者审计单列。以可提取命令块驱动回放，避免另写一套测试命令。

## 回归

- A18 首次使用。仅照 README 和入门页逐步执行并计时。预期五分钟内得到示例结果，不需要 Python、研发工具或源码，下载时间另记。
