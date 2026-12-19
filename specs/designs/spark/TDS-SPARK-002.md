---
schemaVersion: '1.0'
id: TDS-SPARK-002
type: design
title: 四环境冒烟
domain: SPARK
revision: 1
status: REVIEWING
requirements:
- NFR-SPARK-001
- TR-TEST-003
targetVersion: 5.0.0
references:
- docs/planning/05-spark-compatibility.md
---

# TDS-SPARK-002 · 四环境冒烟

## 设计边界

依据 [既有设计](../../../docs/planning/05-spark-compatibility.md)。每个 Profile 构建一次，在对应两个 JDK 装载同一构件并执行扩展查询。

## 状态与失败

记录 driver 和 executor 的构件标识，缺环境不能借用其他组合结果。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- NFR-SPARK-001 · 在各自两个 JDK 组合执行扩展查询和一次同步，核对四个环境均产生相同预期键集和构件清单。遗漏任一组合时，核心认证保持未完成。
- TR-TEST-003 · 串行及并行执行构建矩阵，核对没有跨线缓存覆盖且附测试结果。其中一个构建命令失败时，流水线返回失败并保留该组合日志。
