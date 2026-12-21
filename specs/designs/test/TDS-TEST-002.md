---
schemaVersion: '1.0'
id: TDS-TEST-002
type: design
title: 无 Python 发行验证
domain: TEST
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- TR-TEST-004
references:
- docs/planning/distribution-decisions.md
- docs/planning/distribution-plan.md
---

# TDS-TEST-002 · 无 Python 发行验证

## 接口与执行流程

distribution.yml 分离构建与运行。极简环境排除解释器和别名，在构建与运行进程树审计调用。每线 JDK 17 主构建产物按 SHA 分发至两个独立运行环境，额外构建场景独立计数。只挂载包、外置 Spark、测试驱动和数据。失败上传脱敏证据并阻断。

## 验证边界

- AC-TR-TEST-004-01 由 .github/workflows/dev/release/assembly 保证。双线构建、校验、解压并回放轻命令、插件列表、SQL 和 H2，注入一次缺包，核对四组合均来自对应同一产物，全程无 Python 调用，缺包或任一失败阻止合并。

3.5 使用 Scala 2.12 和 JDK 11/17，4.1 使用 Scala 2.13 和 JDK 17/21。构建使用 JDK 17。按各 AC 环境分别留证，未实测组合不推定通过。失败保留原包与脱敏诊断，按变更单 CR-RELEASE-001 回退。
