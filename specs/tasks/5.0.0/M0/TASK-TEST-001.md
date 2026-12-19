---
schemaVersion: '1.0'
id: TASK-TEST-001
type: task
title: 历史语料冻结
domain: TEST
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M0
workPackage: M0.2
requirements:
- TR-TEST-001
designs:
- TDS-COMPAT-001
dependsOn: []
criteria:
- AC-TR-TEST-001-01
- AC-TR-TEST-001-02
components:
- core
verification:
- review
completion:
  commit: 83037e8efeafff1df7586351fb1604ee79181d75
  report: specs/reports/5.0.0/M0/TASK-TEST-001.md
  expected: 历史语法与输出一致，仅保留可替换的引用
  actual: cte-star、alias、escape、nested 的表头与行集均匹配 cases.tsv，随机值替换后解析为 DataTunnelExprCommand，明文负例被拒绝
---

# TASK-TEST-001 · 历史语料冻结

## 交付目标

冻结基线。落实历史语料冻结，起始检查范围为 `core`。把输入 SQL、环境、预期行集及错误位置绑定为语料条目，按包内 SPI 分方向取样。

## 实施边界

在隔离环境准备README、doc 与脱敏 examples。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。源码、说明和发行物三列分别记录，未经执行的方向不得列为通过。不改变无关通路的兼容语义。

## 验收与交付

1. 采集 CTE、星号、别名和转义语句，核对每类均保存输入、环境、预期行集或错误。
2. 遇到含实际凭据的样本，核对入库样本只保留引用且仍可替换重放。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
