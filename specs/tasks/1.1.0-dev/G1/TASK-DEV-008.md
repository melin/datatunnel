---
schemaVersion: '1.0'
id: TASK-DEV-008
type: task
title: 纯合并提交追溯
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
status: IN_PROGRESS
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
---

# TASK-DEV-008 · 纯合并提交追溯

## 交付

索引读取 MERGE_HEAD，历史读取父列表。比较树对象和祖先关系，保留完成记录检查。无法证明纯合并时执行常规规则。

## 验收

双亲、首亲在次亲历史中且树等于次亲时，保留中文标题和 Refs 校验，沿历史检查原始提交。单亲伪装、额外修改、分叉及多亲不得豁免实现字段。保留测试报告，远程操作单独核验。
