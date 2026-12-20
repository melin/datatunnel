---
schemaVersion: '1.0'
id: TASK-REC-001
type: task
title: 未知提交禁止盲重试
domain: REC
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M5
workPackage: M5.4
requirements:
- NFR-REC-001
designs:
- TDS-COMMIT-001
dependsOn:
- TASK-COMMIT-001
criteria:
- AC-NFR-REC-001-01
- AC-NFR-REC-001-02
components:
- core
verification:
- fault-injection
completion:
  commit: b1b4372276f95013aa61ea046638bbe22faa1b52
  report: specs/reports/5.0.0/M5/TASK-REC-001.md
  expected: 触发任务级重试判定，核对停止重复追加并标出待核实范围。读取中断或 Executor 重试，核对缺失输入不能当空表，尝试行数不重复累计为提交
  actual: 在 H2 实际追加 3 行后注入回执丢失，nextAttempt 拒绝，报告保留核实单元和 runId，提交计数 UNKNOWN。读取中断没有调用 sink，允许新的读取尝试
---

# TASK-REC-001 · 未知提交禁止盲重试

## 交付目标

认证真实通路。落实未知提交禁止盲重试，起始检查范围为 `core`。在首次外部写前确定保护与重试条件，故障时区分未发布、已发布和未知。

## 实施边界

在隔离环境准备非幂等写入已发送且回执丢失。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。未知提交保留证据并停止，5.0 不承诺跨重启位点补记。不改变无关通路的兼容语义。

## 验收与交付

1. 触发任务级重试判定，核对停止重复追加并标出待核实范围。
2. 读取中断或 Executor 重试，核对缺失输入不能当空表，尝试行数不重复累计为提交。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
