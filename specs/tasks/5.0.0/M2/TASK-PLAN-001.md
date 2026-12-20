---
schemaVersion: '1.0'
id: TASK-PLAN-001
type: task
title: 基础执行计划
domain: PLAN
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M2
workPackage: M2.3
requirements:
- FR-PLAN-001
designs:
- TDS-CORE-001
dependsOn:
- TASK-JOB-003
criteria:
- AC-FR-PLAN-001-01
- AC-FR-PLAN-001-02
components:
- sdk
- core
verification:
- unit
completion:
  commit: f3f1b4e20045b397b7f5eb2ccd7377cd05ad6817
  report: specs/reports/5.0.0/M2/TASK-PLAN-001.md
  expected: 请求可满足的读取与写入组合，核对计划说明策略来源、上限和目标保证。请求无法满足的幂等保障，核对列出能力缺口且不静默降级
  actual: 请求 20 路并发时源 8、资源 6、目标 4 得出上限 4。仅支持 AT_LEAST_ONCE 时明确拒绝 IDEMPOTENT
---

# TASK-PLAN-001 · 基础执行计划

## 交付目标

统一执行内核。落实基础执行计划，起始检查范围为 `core`。Planner 校验能力和资源，Driver 分配运行上下文并传递稳定单元与尝试标识。

## 实施边界

在隔离环境准备源、目标能力及资源上限已知。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。清理视图、缓存和连接，失败也产生终态，未确认写入数保持未知。不改变无关通路的兼容语义。

## 验收与交付

1. 请求可满足的读取与写入组合，核对计划说明策略来源、上限和目标保证。
2. 请求无法满足的幂等保障，核对列出能力缺口且不静默降级。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
