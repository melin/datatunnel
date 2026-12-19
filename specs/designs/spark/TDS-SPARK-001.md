---
schemaVersion: '1.0'
id: TDS-SPARK-001
type: design
title: 内部接口隔离
domain: SPARK
revision: 1
status: REVIEWING
requirements:
- TR-SPARK-001
- TR-SPARK-002
- TR-SPARK-003
- TR-SPARK-004
targetVersion: 5.0.0
references:
- docs/planning/05-spark-compatibility.md
---

# TDS-SPARK-001 · 内部接口隔离

## 设计边界

依据 [既有设计](../../../docs/planning/05-spark-compatibility.md)。稳定接口保留在 adapter-api，版本实现隔离 ParserInterface、命令、方言异常、Catalog 和监听器。

## 状态与失败

运行包只带一个适配器，错误分类与行列定位跨版本对照。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- TR-SPARK-001 · 分别编译版本桥接实现，核对仅目标接口包含对应方法时覆写 parseRoutineParam。在 3.5 组合加载 4.1 桥接时，检测不匹配而不进入作业。
- TR-SPARK-002 · 用限定名执行扩展命令，核对读取指定 Catalog 的表且扩展入口不变。访问不存在的 Catalog时，返回原始限定名错误，不回退到默认表。
- TR-SPARK-003 · 分别触发两参和五参异常分类路径，核对保留 SQLState 和相同错误类别。模拟不可重试的约束异常时，不会归类为瞬时网络错误。
- TR-SPARK-004 · 捕获 SQL Execution 与 Task 尝试，核对运行与指标按唯一执行标识关联。重试同一分片时，不把失败尝试计为两次提交。
