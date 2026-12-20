---
schemaVersion: '1.0'
id: TASK-FILE-002
type: task
title: 对象存储别名
domain: FILE
revision: 1
status: IN_PROGRESS
size: M
targetVersion: 5.0.0
milestone: M5
workPackage: M5.3
requirements:
- FR-FILE-002
designs:
- TDS-CONN-002
dependsOn:
- TASK-FILE-001
criteria:
- AC-FR-FILE-002-01
- AC-FR-FILE-002-02
components:
- connectors
- common
verification:
- integration
blocked: true
blockReason: 缺少独立 OSS 测试桶和端点，待 OSS 与 MinIO 使用相同键名交叉读写核对。
---

# TASK-FILE-002 · 对象存储别名

## 交付目标

认证真实通路。落实对象存储别名，起始检查范围为 `connectors`。按协议、驱动、目标版本、方向建认证记录，复制与导出使用独立目录和输出清单。

## 实施边界

在隔离环境准备OSS、MinIO 各自隔离桶和相同键名。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。旧插件可发现不等于可写，未通过真实方向测试不得标为正式支持。不改变无关通路的兼容语义。

## 验收与交付

1. 通过别名写入后按同端点读取，核对清单一致，配置不串用。
2. 使用未配置端点，核对不回退向另一个存储写入。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
