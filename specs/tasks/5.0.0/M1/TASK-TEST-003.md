---
schemaVersion: '1.0'
id: TASK-TEST-003
type: task
title: CI 隔离运行
domain: TEST
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M1
workPackage: M1.3
requirements:
- TR-TEST-003
designs:
- TDS-SPARK-002
dependsOn:
- TASK-SPARK-005
- TASK-BUILD-004
criteria:
- AC-TR-TEST-003-01
- AC-TR-TEST-003-02
components:
- core
verification:
- build
completion:
  commit: 2902ba07951c7f7927b4bee2d63bf40993fbd528
  report: specs/reports/5.0.0/M1/TASK-TEST-003.md
  expected: 独立工作目录和依赖缓存，串行及并行通过，单线失败保留日志并阻断
  actual: 两种顺序共四次构建成功，每次 DistCp 两项测试通过，类扫描分别为 162911 和 156677。互斥 Profile 退出 1 并保留 build-3.5.log
---

# TASK-TEST-003 · CI 隔离运行

## 交付目标

隔离运行版本。落实CI 隔离运行，起始检查范围为 `core`。每个 Profile 构建一次，在对应两个 JDK 装载同一构件并执行扩展查询。

## 实施边界

在隔离环境准备两个独立工作目录。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。记录 driver 和 executor 的构件标识，缺环境不能借用其他组合结果。不改变无关通路的兼容语义。

## 验收与交付

1. 串行及并行执行构建矩阵，核对没有跨线缓存覆盖且附测试结果。
2. 其中一个构建命令失败，核对流水线返回失败并保留该组合日志。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
