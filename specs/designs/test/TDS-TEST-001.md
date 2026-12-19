---
schemaVersion: '1.0'
id: TDS-TEST-001
type: design
title: 历史风险复现
domain: TEST
revision: 1
status: REVIEWING
requirements:
- FR-JDBC-001
- FR-KAFKA-001
- FR-KAFKA-002
- FR-COMMIT-002
- FR-OBS-001
- NFR-PERF-001
targetVersion: 5.0.0
references:
- docs/planning/02-current-state.md
---

# TDS-TEST-001 · 历史风险复现

## 设计边界

依据 [既有设计](../../../docs/planning/02-current-state.md)。为 R01～R06 固定最小数据、触发点和可观察输出，在隔离目标比较修复前后结果。

## 状态与失败

优先守住发布边界，无法复现时记录环境和差异，不能直接关闭风险。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- FR-JDBC-001 · 读取全表并对照单连接结果，核对使用实际最大值，键集相同且没有重复行。读取空表与单行表时，零行与一行均正确，无反向边界。
- FR-KAFKA-001 · 启动后等一批完成并主动停止，核对停止原因为正常且无空对象异常。注入目标不可用时，保留真实异常并返回失败。
- FR-KAFKA-002 · 按已声明的保证重放同批，核对实际重复与选值符合声明，未声明顺序时不声称保留最新值。请求未认证的一次提交保证时，执行前拒绝，保留原 checkpoint。

## 基线追加

R01 在隔离测试表中模拟首批写入中断并保留旧键集。R04 对比事件流与命令日志，明确尝试行数和实际提交的差异。R06 记录第一次分片加载前的 SQL 次数及耗时。M0 只复现并归档，M2 和 M5 的实际行为验收不能由复现记录代替。
