---
schemaVersion: '1.0'
id: TDS-DOC-009
type: design
title: 五分钟用户入口
domain: DOC
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- TR-DOC-009
references:
- docs/planning/distribution-decisions.md
- docs/planning/distribution-plan.md
---

# TDS-DOC-009 · 五分钟用户入口

## 接口与执行流程

README 仅保留先决条件与首跑链接。按运行线展示校验、解压、设置环境、doctor、SQL 与预期输出。贡献者审计单列。以可提取命令块驱动回放，避免另写一套测试命令。

## 验证边界

- AC-TR-DOC-009-01 由 README.md/docs/examples/dev/docs 保证。仅照 README 和入门页逐步执行并计时，核对五分钟内得到示例结果，不需要 Python、研发工具或源码，下载时间另记。

3.5 使用 Scala 2.12 和 JDK 11/17，4.1 使用 Scala 2.13 和 JDK 17/21。构建使用 JDK 17。按各 AC 环境分别留证，未实测组合不推定通过。失败保留原包与脱敏诊断，按变更单 CR-RELEASE-001 回退。
