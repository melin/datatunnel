---
schemaVersion: '1.0'
id: TDS-CONN-002
type: design
title: 专用通道兼容
domain: CONN
revision: 1
status: REVIEWING
requirements:
- FR-JDBC-005
- FR-FILE-002
- FR-OLAP-001
- FR-DISTCP-001
- FR-EXPORT-001
targetVersion: 5.0.0
references:
- docs/planning/06-connector-architecture.md
---

# TDS-CONN-002 · 专用通道兼容

## 设计边界

依据 [既有设计](../../../docs/planning/06-connector-architecture.md)。按协议、驱动、目标版本、方向建认证记录，复制与导出使用独立目录和输出清单。

## 状态与失败

旧插件可发现不等于可写，未通过真实方向测试不得标为正式支持。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- FR-JDBC-005 · 通过各自方言读写再对照键值，核对每一方向单列驱动与结果。任一方言不支持精度时，给出明确转换错误，不默默截断。
- FR-FILE-002 · 通过别名写入后按同端点读取，核对清单一致，配置不串用。使用未配置端点时，不回退向另一个存储写入。
- FR-OLAP-001 · 分别执行批量导入和读取，核对按数据库和方向保留各自核对结果。一端导入报告失败时，仅失败组合阻断且不得借另一端认证。
- FR-DISTCP-001 · 按排除规则执行无删除复制并开启限速，核对目标清单及内容一致，记录实际限速范围。复制中断时，报告未完成文件且不误报整批成功。
- FR-EXPORT-001 · 分别执行 CSV、JSON、TXT、XLSX 导出并独立解析，核对各格式行数、字段值和表头符合配置。提供不支持的后缀时，给出格式错误并保留既有文件。
