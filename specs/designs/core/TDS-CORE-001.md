---
schemaVersion: '1.0'
id: TDS-CORE-001
type: design
title: 执行上下文与事件
domain: CORE
revision: 1
status: REVIEWING
requirements:
- FR-CORE-001
- FR-PLAN-001
- FR-OBS-001
targetVersion: 5.0.0
references:
- docs/planning/08-runtime-design.md
---

# TDS-CORE-001 · 执行上下文与事件

## 设计边界

依据 [既有设计](../../../docs/planning/08-runtime-design.md)。Planner 校验能力和资源，Driver 分配运行上下文并传递稳定单元与尝试标识。

## 状态与失败

清理视图、缓存和连接，失败也产生终态，未确认写入数保持未知。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- FR-CORE-001 · 对其中一个表执行第二次尝试，核对Job 和单元稳定，Run 区分两次，Attempt 递增。取消其中一次运行时，另一运行的临时视图、许可和事件不受污染。
- FR-PLAN-001 · 请求可满足的读取与写入组合，核对计划说明策略来源、上限和目标保证。请求无法满足的幂等保障时，列出能力缺口且不静默降级。
- FR-OBS-001 · 依次收集运行事件和终态，核对每份报告含独立执行标识和可核实的读取指标。目标未返回已提交行数时，报告明确未知而非伪造零或空成功。
