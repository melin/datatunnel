---
schemaVersion: '1.0'
id: TASK-COMPAT-003
type: task
title: 原生语法差异白名单审查
domain: COMPAT
revision: 1
status: DONE
size: S
targetVersion: 5.0.0
milestone: M3
workPackage: M3.3
requirements:
- NFR-COMPAT-002
designs:
- TDS-SQL-003
dependsOn:
- TASK-COMPAT-002
criteria:
- AC-NFR-COMPAT-002-01
- AC-NFR-COMPAT-002-02
components:
- core
verification:
- integration
completion:
  commit: f2dcba3991a5533c6869366a4bbfc7e770f13b8a
  report: specs/reports/5.0.0/M3/TASK-COMPAT-003.md
  expected: 未批准差异阻断回归
  actual: 四组合均经 parsePlan 原样委托，七个场景零差异，非法语句位置 2:22。逐字节相同的对照输出见 [native.tsv](native.tsv)。单测分别修改入口、错误行、错误列、行集并清空语料，均被拒绝
---

# TASK-COMPAT-003 · 原生语法差异白名单审查

## 交付目标

从新旧解析结果提取不一致样例，逐条检查错误行列与回退入口。

## 验收与交付

未附迁移批准的差异必须阻断回归。提交可重放脚本和结果差异。复用前置任务的构件，不扩大已批准范围。
