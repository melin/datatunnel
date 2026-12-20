---
schemaVersion: '1.0'
id: TASK-CLI-005
type: task
title: 发行版本识别
domain: CLI
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- FR-CLI-004
designs:
- TDS-CLI-004
criteria:
- AC-FR-CLI-004-01
- AC-FR-CLI-004-02
dependsOn:
- TASK-RELEASE-001
workPackage: M6.1
milestone: M6
components:
- assembly
verification:
- end-to-end
completion:
  commit: 417ea6040fe695f7c8b5c7c6a705cb223118f39c
  report: specs/reports/5.0.0/M6/TASK-CLI-005.md
  expected: 输出产品版本、提交、Spark 和 Scala 版本以及当前 Java 版本，与清单一致。另需移除清单或交换两条线的清单，确认返回非零并指出缺失或冲突，不猜测构建身份
  actual: 四组 version 和 doctor 成功。缺失或交换清单、混入异线 Scala、移除 MySQL 驱动均非零退出且给出诊断
---

# TASK-CLI-005 · 发行版本识别

## 交付

实现 version 并提供可重放测试。构建时从同一提交生成版本清单，启动时对照本地运行库坐标与清单摘要。Java 取自当前进程。无需 SparkSession，输出不依赖 Git 仓库或网络。

## 验收

输出产品版本、提交、Spark 和 Scala 版本以及当前 Java 版本，与清单一致。另需移除清单或交换两条线的清单，确认返回非零并指出缺失或冲突，不猜测构建身份。保存摘要与脱敏输出。
