---
schemaVersion: '1.0'
id: TDS-CONN-001
type: design
title: 注册和能力
domain: CONN
revision: 1
status: REVIEWING
requirements:
- FR-CONN-001
- FR-CONN-002
- TR-CONN-002
targetVersion: 5.0.0
references:
- docs/planning/06-connector-architecture.md
---

# TDS-CONN-001 · 注册和能力

## 设计边界

依据 [既有设计](../../../docs/planning/06-connector-architecture.md)。启动时加载描述符，统一名称和别名索引，旧 Bee SPI 通过适配器包装。

## 状态与失败

同名冲突输出双方，能力与实际键或目标版本不匹配则拒绝。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- FR-CONN-001 · 用主名称和别名分别执行 HELP 与读取，核对两次解析同一提供者且不需修改 Core。另一实现声明相同别名时，拒绝并报告双方来源。
- FR-CONN-002 · 请求按唯一键更新，核对返回可执行计划并保留键定义。移除唯一键再做预检时，明确拒绝该组合。
- TR-CONN-002 · 用目标 Scala 重新构建并加载，核对历史标识正确分方向解析。旧插件没有声明提交能力时，不自动赋予原子提交保证。
