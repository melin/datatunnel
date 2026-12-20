---
schemaVersion: '1.0'
id: TASK-KAFKA-001
type: task
title: 普通消息流停止
domain: KAFKA
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M0
workPackage: M0.3
requirements:
- FR-KAFKA-001
designs:
- TDS-TEST-001
dependsOn:
- TASK-BUILD-002
criteria:
- AC-FR-KAFKA-001-01
- AC-FR-KAFKA-001-02
components:
- connectors/kafka
verification:
- integration
completion:
  commit: 659ca84a5ffed61a9d7f730f6fc46e3e05431bb0
  report: specs/reports/5.0.0/M0/TASK-KAFKA-001.md
  expected: 主动停流正常返回，目标不可用时向调用方报告真实故障
  actual: Kafka 3.9.2 两条同键 JSON 输入，两个 JDK 均观察到 initial 和 retry 正常停止。向不可达目标发送时根因为 Kafka TimeoutException，等待元数据 5000 ms
---

# TASK-KAFKA-001 · 普通消息流停止

## 交付目标

冻结基线。落实普通消息流停止，起始检查范围为 `connectors/kafka`。为 R01～R06 固定最小数据、触发点和可观察输出，在隔离目标比较修复前后结果。

## 实施边界

在隔离环境准备独立 topic、隔离 checkpoint 和 JSON 样本。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。优先守住发布边界，无法复现时记录环境和差异，不能直接关闭风险。不改变无关通路的兼容语义。

## 验收与交付

1. 启动后等一批完成并主动停止，核对停止原因为正常且无空对象异常。
2. 注入目标不可用，核对保留真实异常并返回失败。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
