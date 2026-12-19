---
schemaVersion: '1.0'
id: TDS-JDBC-001
type: design
title: 方言与驱动
domain: JDBC
revision: 1
status: REVIEWING
requirements:
- FR-JDBC-002
- TR-JDBC-001
targetVersion: 5.0.0
references:
- docs/planning/06-connector-architecture.md
---

# TDS-JDBC-001 · 方言与驱动

## 设计边界

依据 [既有设计](../../../docs/planning/06-connector-architecture.md)。隔离驱动和私有依赖，共享 DataFrame 类型，方言提供引用、类型和批写策略。

## 状态与失败

提交前拒绝二进制冲突，关闭连接后释放驱动资源。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- FR-JDBC-002 · 执行带条件的并行读取并与单连接比较，核对记录集合无遗漏和重复，业务谓词独立生效。改用自定义 query 且未配置分片时，单连接正确读取投影和过滤结果。
- TR-JDBC-001 · 通过 Dialect SPI 查询元数据并读写，核对两端驱动一致，标识符正确引用。驱动缺失或 Scala 构件冲突时，预检报告缺失组件，不部分启动。
