---
schemaVersion: '1.0'
id: TASK-CORE-001
type: task
title: 运行身份隔离
domain: CORE
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M2
workPackage: M2.3
requirements:
- FR-CORE-001
designs:
- TDS-CORE-001
dependsOn:
- TASK-JOB-001
criteria:
- AC-FR-CORE-001-01
- AC-FR-CORE-001-02
components:
- core
verification:
- integration
completion:
  commit: 32d17303186b07d964c8e44422756d99055dde8c
  report: specs/reports/5.0.0/M2/TASK-CORE-001.md
  expected: 对其中一个表执行第二次尝试，核对Job 和单元稳定，Run 区分两次，Attempt 递增。取消其中一次运行，核对另一运行的临时视图、许可和事件不受污染
  actual: 四组合均保留另一会话的 11 行视图，取消后许可数为 1，最终归还 2，显式第二次尝试继承作业和单元身份
---

# TASK-CORE-001 · 运行身份隔离

## 交付目标

统一执行内核。落实运行身份隔离，起始检查范围为 `core`。Planner 校验能力和资源，Driver 分配运行上下文并传递稳定单元与尝试标识。

## 实施边界

在隔离环境准备同一逻辑作业的两次执行。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。清理视图、缓存和连接，失败也产生终态，未确认写入数保持未知。不改变无关通路的兼容语义。

## 验收与交付

1. 对其中一个表执行第二次尝试，核对Job 和单元稳定，Run 区分两次，Attempt 递增。
2. 取消其中一次运行，核对另一运行的临时视图、许可和事件不受污染。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
