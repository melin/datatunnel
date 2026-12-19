---
schemaVersion: '1.0'
id: TDS-LAKE-001
type: design
title: 独立湖表读写
domain: LAKE
revision: 1
status: REVIEWING
requirements:
- FR-LAKE-001
- FR-LAKE-002
targetVersion: 5.0.0
references:
- docs/planning/09-data-sync.md
---

# TDS-LAKE-001 · 独立湖表读写

## 设计边界

依据 [既有设计](../../../docs/planning/09-data-sync.md)。把 Catalog 和专用 Runtime 移到各湖表插件，执行数据库入湖与隔离回写。

## 状态与失败

保持 Kafka 原路径兼容，缺匹配 Runtime 明确标记未认证。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- FR-LAKE-001 · 写入隔离 Paimon 表再经 Spark 回写 JDBC，核对往返主键集合与金额精度一致。缺匹配 Paimon Runtime时，写入前指出缺口。
- FR-LAKE-002 · 写入 Iceberg 并按限定名回读，核对核对值及分区，Kafka 插件不作为前提。加载错误版本的 Runtime时，禁止混装并提示目标版本。
