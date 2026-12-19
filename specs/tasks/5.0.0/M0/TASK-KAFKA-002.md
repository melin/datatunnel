---
schemaVersion: '1.0'
id: TASK-KAFKA-002
type: task
title: 微批重放边界
domain: KAFKA
revision: 1
status: IN_PROGRESS
size: M
targetVersion: 5.0.0
milestone: M0
workPackage: M0.3
requirements:
- FR-KAFKA-002
designs:
- TDS-TEST-001
dependsOn:
- TASK-BUILD-002
criteria:
- AC-FR-KAFKA-002-01
- AC-FR-KAFKA-002-02
components:
- connectors/kafka
verification:
- fault-injection
---

# TASK-KAFKA-002 · 微批重放边界

## 交付目标

冻结基线。落实微批重放边界，起始检查范围为 `connectors/kafka`。为 R01～R06 固定最小数据、触发点和可观察输出，在隔离目标比较修复前后结果。

## 实施边界

在隔离环境准备同批含相同键两个值的普通消息。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。优先守住发布边界，无法复现时记录环境和差异，不能直接关闭风险。不改变无关通路的兼容语义。

## 验收与交付

1. 按已声明的保证重放同批，核对实际重复与选值符合声明，未声明顺序时不声称保留最新值。
2. 请求未认证的一次提交保证，核对执行前拒绝，保留原 checkpoint。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
