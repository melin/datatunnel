---
schemaVersion: '1.0'
id: TASK-SDK-002
type: task
title: 参数元数据导出
domain: SDK
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M4
workPackage: M4.3
requirements:
- FR-SDK-001
designs:
- TDS-SDK-001
dependsOn:
- TASK-CONN-003
criteria:
- AC-FR-SDK-001-01
- AC-FR-SDK-001-02
components:
- api
verification:
- unit
completion:
  commit: 104ff9afb8e899908427ed6f171c9a786baf8430
  report: specs/reports/5.0.0/M4/TASK-SDK-002.md
  expected: 生成 HELP、JSON Schema、中文参数表，核对类型、默认值、约束和方向一致且敏感值不展示。提交非法枚举项，核对校验结果与公开元数据一致
  actual: OptionChecks 验证方向、枚举、条件、默认值和敏感默认值隐藏，PluginChecks 对照 SQL HELP 并拒绝非法 mode 或缺少条件 start 的配置
---

# TASK-SDK-002 · 参数元数据导出

## 交付目标

扩展插件。落实参数元数据导出，起始检查范围为 `api`。由统一字段模型导出 HELP、JSON Schema 和 SDK 模板，按方向组装 TCK。

## 实施边界

在隔离环境准备含必填、枚举、条件项和敏感项的插件。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。空白环境安装，错误描述和缺依赖必须可诊断。不改变无关通路的兼容语义。

## 验收与交付

1. 生成 HELP、JSON Schema、中文参数表，核对类型、默认值、约束和方向一致且敏感值不展示。
2. 提交非法枚举项，核对校验结果与公开元数据一致。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
