---
schemaVersion: '1.0'
id: TASK-DEV-008
type: task
title: 纯合并提交追溯
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
status: DONE
size: M
requirements:
- TR-DEV-007
designs:
- TDS-DEV-003
criteria:
- AC-TR-DEV-007-01
dependsOn: []
workPackage: G1.1
milestone: G1
components:
- tools/requirements
verification:
- unit
completion:
  commit: 2200cc0729892d7a0a9488ffc3fc48011301345e
  report: specs/reports/governance/TASK-DEV-008.md
  expected: 双亲、首亲在次亲历史中且树等于次亲时，保留中文标题和 Refs 校验，沿历史检查原始提交
  actual: 真实临时仓库的索引与历史均通过。额外文件改动、无效引用及缺失 Refs 被拒绝。
---

# TASK-DEV-008 · 纯合并提交追溯

## 交付

索引读取 MERGE_HEAD，历史读取父列表。比较树对象和祖先关系，保留完成记录检查。无法证明纯合并时执行常规规则。

## 验收

双亲、首亲在次亲历史中且树等于次亲时，保留中文标题和 Refs 校验，沿历史检查原始提交。单亲伪装、额外修改、分叉及多亲不得豁免实现字段。保留测试报告，远程操作单独核验。
