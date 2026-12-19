---
schemaVersion: '1.0'
id: TDS-COMMIT-002
type: design
title: 安全覆盖与重放
domain: COMMIT
revision: 1
status: REVIEWING
requirements:
- FR-COMMIT-001
- NFR-REC-002
targetVersion: 5.1.0
references:
- docs/planning/09-data-sync.md
---

# TDS-COMMIT-002 · 安全覆盖与重放

## 设计边界

依据 [既有设计](../../../docs/planning/09-data-sync.md)。隔离暂存完成后核对行集、对象依赖和目标版本，再执行受保护的原子发布。

## 状态与失败

核对或版本复检失败保留旧表，无法确认发布则按提交键核实。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- FR-COMMIT-001 · 暂存核对成功后执行受保护切换，核对只可见完整版本，保留依赖对象和发布凭证。写入一半中断、校验失败或目标版本变化时，旧内容与依赖不变，位点不前进，清理不删除恢复证据。
- NFR-REC-002 · 重放同一固定窗口，核对最终键值等价且记录实际保障，不推断全局事务。删除范围不完整或比例超限时，未执行物理删除，明确拒绝并给出范围。
