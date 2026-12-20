---
schemaVersion: '1.0'
id: TASK-DOC-005
type: task
title: 连接器元数据
domain: DOC
revision: 1
targetVersion: 5.0.0
status: DONE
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
completion:
  commit: cad9f38ed917f54f653cf085261a18a7b5092bc4
  report: specs/reports/5.0.0/D1/TASK-DOC-005.md
  expected: 按源码生成参数与双线快照矩阵，保留手写内容
  actual: 71 组服务方向与实现覆盖，生成器复跑无差异。重复标记和漂移负例通过。
---

# TASK-DOC-005 · 连接器元数据

## 交付

读取 SPI 和选项继承链，对照固定构件清单，仅替换标记区。

## 验收

按源码生成参数与双线快照矩阵，保留手写内容。缺页或生成区漂移拒绝通过。保留测试报告，远程操作单独核验。
