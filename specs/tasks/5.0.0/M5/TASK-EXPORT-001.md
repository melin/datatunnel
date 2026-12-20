---
schemaVersion: '1.0'
id: TASK-EXPORT-001
type: task
title: 导出格式兼容
domain: EXPORT
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M5
workPackage: M5.3
requirements:
- FR-EXPORT-001
designs:
- TDS-CONN-002
dependsOn:
- TASK-CORE-003
criteria:
- AC-FR-EXPORT-001-01
- AC-FR-EXPORT-001-02
components:
- core
verification:
- integration
completion:
  commit: 81ba95152305a4eb2ef9d6f2ad7e881d2013f4d8
  report: specs/reports/5.0.0/M5/TASK-EXPORT-001.md
  expected: 分别执行 CSV、JSON、TXT、XLSX 导出并独立解析，核对各格式行数、字段值和表头符合配置。提供不支持的后缀，核对给出格式错误并保留既有文件
  actual: 独立解析 CSV、JSON、TXT 和 XLSX 核对逗号、中文和 XML 特殊字符，CSV 与工作簿带表头，文本和 JSON 两条记录，未知后缀保留已有文件
---

# TASK-EXPORT-001 · 导出格式兼容

## 交付目标

认证真实通路。落实导出格式兼容，起始检查范围为 `core`。按协议、驱动、目标版本、方向建认证记录，复制与导出使用独立目录和输出清单。

## 实施边界

在隔离环境准备固定有序小表及独立输出目录。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。旧插件可发现不等于可写，未通过真实方向测试不得标为正式支持。不改变无关通路的兼容语义。

## 验收与交付

1. 分别执行 CSV、JSON、TXT、XLSX 导出并独立解析，核对各格式行数、字段值和表头符合配置。
2. 提供不支持的后缀，核对给出格式错误并保留既有文件。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
