---
schemaVersion: '1.0'
id: TASK-JDBC-003
type: task
title: 方言注册与驱动分发
domain: JDBC
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M4
workPackage: M4.2
requirements:
- TR-JDBC-001
designs:
- TDS-JDBC-001
dependsOn:
- TASK-CONN-002
criteria:
- AC-TR-JDBC-001-01
- AC-TR-JDBC-001-02
components:
- connectors/jdbc
- common
verification:
- integration
completion:
  commit: 493815e8734b935e96e540b48512cf9e6666e034
  report: specs/reports/5.0.0/M4/TASK-JDBC-003.md
  expected: 通过 Dialect SPI 查询元数据并读写，核对两端驱动一致，标识符正确引用。驱动缺失或 Scala 构件冲突，核对预检报告缺失组件，不部分启动
  actual: DriverChecks 在每组 local-cluster 两个独立 executor JVM 完成八次外部驱动读写，H2 2.3.232 版本一致，保留字 select 通过引用和元数据核对。缺失文件、缺少驱动类、Scala
    冲突在 addFile 前拒绝
---

# TASK-JDBC-003 · 方言注册与驱动分发

## 交付目标

扩展插件。落实方言注册与驱动分发，起始检查范围为 `connectors/jdbc`。隔离驱动和私有依赖，共享 DataFrame 类型，方言提供引用、类型和批写策略。

## 实施边界

在隔离环境准备外置驱动、两个执行节点及带保留字的字段。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。提交前拒绝二进制冲突，关闭连接后释放驱动资源。不改变无关通路的兼容语义。

## 验收与交付

1. 通过 Dialect SPI 查询元数据并读写，核对两端驱动一致，标识符正确引用。
2. 驱动缺失或 Scala 构件冲突，核对预检报告缺失组件，不部分启动。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
