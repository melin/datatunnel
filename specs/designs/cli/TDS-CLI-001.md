---
schemaVersion: '1.0'
id: TDS-CLI-001
type: design
title: 统一提交接口
domain: CLI
revision: 1
status: REVIEWING
requirements:
- FR-CLI-001
targetVersion: 5.0.0
references:
- docs/planning/07-sql-dsl.md
---

# TDS-CLI-001 · 统一提交接口

## 设计边界

依据 [既有设计](../../../docs/planning/07-sql-dsl.md)。CLI 调用同一 SDK 与 spark-submit，区分只读命令和执行命令，报告与日志分离。

## 状态与失败

部分成功、参数错误和执行失败均返回可区分的非零状态。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- FR-CLI-001 · 从独立 CLI 执行 run、validate、explain，核对执行行集一致，只读无副作用，JSON 与日志分流。参数错误和运行失败分别发生时，返回可区分的非零状态。
