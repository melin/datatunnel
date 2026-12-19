---
schemaVersion: '1.0'
id: TDS-SDK-001
type: design
title: 描述与认证
domain: SDK
revision: 1
status: REVIEWING
requirements:
- FR-SDK-001
- TR-SDK-001
targetVersion: 5.0.0
references:
- docs/planning/06-connector-architecture.md
---

# TDS-SDK-001 · 描述与认证

## 设计边界

依据 [既有设计](../../../docs/planning/06-connector-architecture.md)。由统一字段模型导出 HELP、JSON Schema 和 SDK 模板，按方向组装 TCK。

## 状态与失败

空白环境安装，错误描述和缺依赖必须可诊断。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- FR-SDK-001 · 生成 HELP、JSON Schema、中文参数表，核对类型、默认值、约束和方向一致且敏感值不展示。提交非法枚举项时，校验结果与公开元数据一致。
- TR-SDK-001 · 独立构建、离线安装并运行读取 TCK，核对无需编译 Core，真实读到样本行。将仅读插件作为目标时，认证拒绝写入方向。
