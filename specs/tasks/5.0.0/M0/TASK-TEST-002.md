---
schemaVersion: '1.0'
id: TASK-TEST-002
type: task
title: 文件与覆盖基准
domain: TEST
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M0
workPackage: M0.4
requirements:
- TR-TEST-002
designs:
- TDS-PERF-001
dependsOn:
- TASK-BUILD-002
criteria:
- AC-TR-TEST-002-01
- AC-TR-TEST-002-02
components:
- core
verification:
- benchmark
completion:
  commit: e72497c931fe353a72b9e984214bcda020961e23
  report: specs/reports/5.0.0/M0/TASK-TEST-002.md
  expected: 输出文件与源清单一致，缺文件拒绝，覆盖后仅保留新键
  actual: 两次 DistCp 的 32 个相对路径和 SHA-256 一致，删除一份后均拒绝。隔离目标主键由 1～10000 换为 10001～30000，排序摘要一致
---

# TASK-TEST-002 · 文件与覆盖基准

## 交付目标

冻结基线。落实文件与覆盖基准，起始检查范围为 `core`。生成固定种子的窄表、宽表、倾斜表与文件树，冻结输入校验和与资源预算。

## 实施边界

在隔离环境准备同一文件树、固定旧表和预期校验和。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。先核对结果再比较耗时，缓存冷热和源端连接峰值分开报告。不改变无关通路的兼容语义。

## 验收与交付

1. 分别复制文件和批量覆盖，核对输出清单、耗时和旧新行集可复核。
2. 减少一份目标文件，核对正确性校验失败且该结果不作性能基线。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
