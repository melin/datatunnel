---
schemaVersion: '1.0'
id: TASK-DOC-011
type: task
title: 独立手册入口与跨仓库校验
domain: DOC
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- TR-DOC-001
- TR-DOC-007
- TR-DOC-008
designs:
- TDS-DOC-001
- TDS-DOC-007
- TDS-DOC-008
criteria:
- AC-TR-DOC-001-01
- AC-TR-DOC-007-01
- AC-TR-DOC-008-01
dependsOn: []
workPackage: D2.9
milestone: D2
components:
- README.md
- docs
- dev/docs
- .github/workflows
- tools/requirements
- AGENTS.md
- .agents/skills
- specs/governance
- connectors
- examples
verification:
- unit
completion:
  commit: 9409122a23c4db072abeb2ef28afc634a78c2ce8
  report: specs/reports/5.0.0/D2/TASK-DOC-011.md
  expected: 主仓库只保留规划，锁定网站检查，失效链接和生成漂移阻断
  actual: 迁移比对 103 页一致，检查 104 页、38 个服务及 86 个 SQL。主机 13+5+37 项通过。
---

# TASK-DOC-011 · 独立手册入口与跨仓库校验

## 交付

迁移用户入口，保留规划和可执行示例，以网站仓库的固定提交核对手册。只在显式指定的网站工作区同步生成段。

## 验收

比对全部迁移页面，检查站内导航、源码链接、SPI、双线参数、示例和安全负例。复核 CI 只读校验及完整矩阵，记录远程结果。
