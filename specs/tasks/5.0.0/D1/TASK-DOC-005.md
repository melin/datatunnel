---
schemaVersion: '1.0'
id: TASK-DOC-005
type: task
title: 连接器元数据
domain: DOC
revision: 1
targetVersion: 5.0.0
status: IN_PROGRESS
size: M
requirements:
- TR-DOC-005
designs:
- TDS-DOC-005
criteria:
- AC-TR-DOC-005-01
dependsOn: []
workPackage: D1.5
milestone: D1
components:
- dev/docs
verification:
- unit
---

# TASK-DOC-005 · 连接器元数据

## 交付

读取 SPI 和选项继承链，对照固定构件清单，仅替换标记区。

## 验收

按源码生成参数与双线快照矩阵，保留手写内容。缺页或生成区漂移拒绝通过。保留测试报告，远程操作单独核验。
