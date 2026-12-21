---
schemaVersion: '1.0'
id: TASK-DOC-011
type: task
title: 独立手册入口与跨仓库校验
domain: DOC
revision: 1
targetVersion: 5.0.0
status: IN_REVIEW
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
---

# TASK-DOC-011 · 独立手册入口与跨仓库校验

## 交付

迁移用户入口，保留规划和可执行示例，以网站仓库的固定提交核对手册。只在显式指定的网站工作区同步生成段。

## 验收

比对全部迁移页面，检查站内导航、源码链接、SPI、双线参数、示例和安全负例。复核 CI 只读校验及完整矩阵，记录远程结果。
