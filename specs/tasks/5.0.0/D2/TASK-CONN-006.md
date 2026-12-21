---
schemaVersion: '1.0'
id: TASK-CONN-006
type: task
title: 插件加载与双端隔离
domain: CONN
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- TR-CONN-003
designs:
- TDS-CONN-004
criteria:
- AC-TR-CONN-003-01
dependsOn:
- TASK-CONN-005
workPackage: D2.4
milestone: D2
components:
- connectors
- core
- cli
verification:
- integration
completion:
  commit: 6833cefd3b4cc5ccbcb9220106721fc62848b29a
  report: specs/reports/5.0.0/D2/TASK-CONN-006.md
  expected: 预期插件私有类按模块隔离，共享 API 和原生冲突拒绝，Driver 与 Executor 来源一致。
  actual: 四组 local[2] 探针均返回 [hive, log]，CLI 单测通过，Spark 4.1/JDK 17 激活 Hive 后 quick-start 返回 1 和 10.20。
---

# TASK-CONN-006 · 插件加载与双端隔离

## D2-B 交付

构建别名到模块索引，按作业生成依赖闭包，Driver 与 Executor 使用相同摘要和加载顺序。显式父包白名单，私有库冲突时使用独立加载器，关闭时释放资源。禁止静默覆盖共享 API。

## 回归

- A13 类冲突。在两端记录实际类来源并执行读写。预期私有版本互不污染，未选库未加载，别名与公共 ABI 冲突、须进程隔离的组合均拒绝。
