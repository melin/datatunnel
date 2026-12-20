---
schemaVersion: '1.0'
id: TASK-DEV-002
type: task
title: Git 提交关联需求
domain: DEV
revision: 1
targetVersion: 1.0.0-dev
status: DONE
size: S
milestone: DEV
workPackage: DEV.1
requirements:
- TR-DEV-002
designs:
- TDS-DEV-001
dependsOn: []
criteria:
- AC-TR-DEV-002-01
components:
- tools/requirements
verification:
- unit
completion:
  commit: 4757e3724d9ef5d9ce498b722916532c38da1d59
  report: specs/reports/governance/TASK-DEV-002.md
  expected: 校验实际提交快照
  actual: 暂存区与历史树测试通过，伪造和越界 ID 被拒绝
---

# TASK-DEV-002 · Git 提交关联需求

## 交付目标

校验标题、Refs 和实现关联。涉及 `tools/requirements`，不变更产品行为。

## 验收与交付

有效关联通过，缺失、虚构、跨需求或未就绪的实现提交失败，同次新建规格可引用。提交验证结果和变更引用。
