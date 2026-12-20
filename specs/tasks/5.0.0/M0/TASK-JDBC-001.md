---
schemaVersion: '1.0'
id: TASK-JDBC-001
type: task
title: Oracle 分片边界
domain: JDBC
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M0
workPackage: M0.3
requirements:
- FR-JDBC-001
designs:
- TDS-TEST-001
dependsOn:
- TASK-BUILD-002
criteria:
- AC-FR-JDBC-001-01
- AC-FR-JDBC-001-02
components:
- connectors/jdbc
- common
verification:
- integration
completion:
  commit: b8acf15c3ec839392f3527a367d0d6d19544f5f2
  report: specs/reports/5.0.0/M0/TASK-JDBC-001.md
  expected: 按单连接实测上下界生成四个分区，逐键无遗漏或重复，空表与单行表边界正确
  actual: Oracle Free 23 双 JDK 实测 40000 行为 4 分区，空表和单行表各 1 分区。三个样本复用配置对象，全部通过单连接键集逐行删除比对和剩余集合检查
---

# TASK-JDBC-001 · Oracle 分片边界

## 交付目标

冻结基线。落实Oracle 分片边界，起始检查范围为 `connectors/jdbc`。为 R01～R06 固定最小数据、触发点和可观察输出，在隔离目标比较修复前后结果。

## 实施边界

在隔离环境准备相异 ROWID 哈希上下界和四个分片。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。优先守住发布边界，无法复现时记录环境和差异，不能直接关闭风险。不改变无关通路的兼容语义。

## 验收与交付

1. 读取全表并对照单连接结果，核对使用实际最大值，键集相同且没有重复行。
2. 读取空表与单行表，核对零行与一行均正确，无反向边界。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
