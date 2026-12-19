---
schemaVersion: '1.0'
id: TDS-JDBC-002
type: design
title: 基础源目标回归
domain: JDBC
revision: 1
status: REVIEWING
requirements:
- FR-JDBC-003
- FR-JDBC-004
- FR-FILE-001
- FR-SYNC-001
- FR-CORE-003
- NFR-PERF-002
targetVersion: 5.0.0
references:
- docs/planning/06-connector-architecture.md
---

# TDS-JDBC-002 · 基础源目标回归

## 设计边界

依据 [既有设计](../../../docs/planning/06-connector-architecture.md)。按源与目标分别校验字段映射、批次、连接预算与实际提交，S3/HDFS 按存储和格式交叉验证。

## 状态与失败

APPEND 与 REPLACE 分开认证，未证明的语义不可被 AUTO 选择。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- FR-JDBC-003 · 分别按明确约定的批量与更新语义写入，核对核对值和键，LOAD DATA 行为符合声明。要求纯 APPEND 但实现只支持 REPLACE时，禁止自动替换原行。
- FR-JDBC-004 · 用 COPY 导入隔离表并回读，核对行值与源一致且空串区别于 NULL。某批字段超出目标精度时，报告失败范围，不把部分结果标成功。
- FR-FILE-001 · 分别以 CSV、Parquet 写入再读取，核对行集、表头与旧 fileCount 行为可核对。选择未支持的存储格式组合时，拒绝执行且不留下成功标记。
- FR-SYNC-001 · 全量读取并按旧语义合并到单一目标，核对两表所有预期行出现且来源列可追溯。没有匹配表时，报空匹配，禁止把目标误清空。
- FR-CORE-003 · 将 Hive 查询结果分别写入隔离表及 Log，核对行集一致且 Log 描述只声明写入。将 Log 作为读取端时，按方向明确拒绝。
- NFR-PERF-002 · 监测实际活跃连接及读写并发，核对包括统计和重试在内总连接数不超过八。取消任务并重开时，旧许可释放，单一 Executor 不独占全局限额。
