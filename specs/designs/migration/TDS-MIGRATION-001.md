---
schemaVersion: '1.0'
id: TDS-MIGRATION-001
type: design
title: 单写切换与回退
domain: MIGRATION
revision: 1
status: REVIEWING
requirements:
- TR-MIGRATION-001
targetVersion: 5.0.0
references:
- docs/planning/14-migration-guide.md
---

# TDS-MIGRATION-001 · 单写切换与回退

## 设计边界

依据 [既有设计](../../../docs/planning/14-migration-guide.md)。在隔离目标对照，冻结最后成功范围，停旧写入者后切换，按提交状态决定回退。

## 状态与失败

未知结果时冻结写入，不单独回退位点或强制重放。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- TR-MIGRATION-001 · 比较结果后仅切换一位写入者，再模拟回退，核对记录旧新状态和目标一致的恢复点。目标部分发布且结果未知时，冻结切换并保留现场。
