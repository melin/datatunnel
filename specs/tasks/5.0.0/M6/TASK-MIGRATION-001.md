---
schemaVersion: '1.0'
id: TASK-MIGRATION-001
type: task
title: 存量任务回退演练
domain: MIGRATION
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M6
workPackage: M6.3
requirements:
- TR-MIGRATION-001
designs:
- TDS-MIGRATION-001
dependsOn:
- TASK-RELEASE-003
criteria:
- AC-TR-MIGRATION-001-01
- AC-TR-MIGRATION-001-02
components:
- docs/planning
verification:
- end-to-end
completion:
  commit: 4d650aa8f141749a528b0c7840844a94b0abebdf
  report: specs/reports/5.0.0/M6/TASK-MIGRATION-001.md
  expected: 比较结果后仅切换一位写入者，再模拟回退，核对记录旧新状态和目标一致的恢复点。目标部分发布且结果未知，核对冻结切换并保留现场
  actual: 四组均通过四次执行和一次解析，旧新旧三批键值摘要相同。第四批仅一行时保留最后成功批次 3 并拒绝切换及重放
---

# TASK-MIGRATION-001 · 存量任务回退演练

## 交付目标

验收候选包。落实存量任务回退演练，起始检查范围为 `docs/planning`。在隔离目标对照，冻结最后成功范围，停旧写入者后切换，按提交状态决定回退。

## 实施边界

在隔离环境准备隔离的旧环境和新环境使用同一快照。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。未知结果时冻结写入，不单独回退位点或强制重放。不改变无关通路的兼容语义。

## 验收与交付

1. 比较结果后仅切换一位写入者，再模拟回退，核对记录旧新状态和目标一致的恢复点。
2. 目标部分发布且结果未知，核对冻结切换并保留现场。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
