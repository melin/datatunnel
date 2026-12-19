---
schemaVersion: '1.0'
id: TDS-COMMIT-001
type: design
title: 发布故障保护
domain: COMMIT
revision: 1
status: REVIEWING
requirements:
- FR-COMMIT-002
- NFR-REC-001
targetVersion: 5.0.0
references:
- docs/planning/08-runtime-design.md
---

# TDS-COMMIT-001 · 发布故障保护

## 设计边界

依据 [既有设计](../../../docs/planning/08-runtime-design.md)。在首次外部写前确定保护与重试条件，故障时区分未发布、已发布和未知。

## 状态与失败

未知提交保留证据并停止，5.0 不承诺跨重启位点补记。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- FR-COMMIT-002 · 在新数据首分片后中断，核对旧表内容与依赖保留，或不安全路径已在首次写前拒绝。要求无法提供的安全模式时，明确拒绝且不回退普通覆盖。
- NFR-REC-001 · 触发任务级重试判定，核对停止重复追加并标出待核实范围。读取中断或 Executor 重试时，缺失输入不能当空表，尝试行数不重复累计为提交。
