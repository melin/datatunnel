---
schemaVersion: '1.0'
id: TASK-PERF-002
type: task
title: 数据库资源上限
domain: PERF
revision: 1
status: IN_PROGRESS
size: M
targetVersion: 5.0.0
milestone: M5
workPackage: M5.1
requirements:
- NFR-PERF-002
designs:
- TDS-JDBC-002
dependsOn:
- TASK-JDBC-004
- TASK-JDBC-005
criteria:
- AC-NFR-PERF-002-01
- AC-NFR-PERF-002-02
components:
- core
verification:
- integration
---

# TASK-PERF-002 · 数据库资源上限

## 交付目标

认证真实通路。落实数据库资源上限，起始检查范围为 `core`。按源与目标分别校验字段映射、批次、连接预算与实际提交，S3/HDFS 按存储和格式交叉验证。

## 实施边界

在隔离环境准备两个表并行及重试共享连接上限八。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。APPEND 与 REPLACE 分开认证，未证明的语义不可被 AUTO 选择。不改变无关通路的兼容语义。

## 验收与交付

1. 监测实际活跃连接及读写并发，核对包括统计和重试在内总连接数不超过八。
2. 取消任务并重开，核对旧许可释放，单一 Executor 不独占全局限额。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
