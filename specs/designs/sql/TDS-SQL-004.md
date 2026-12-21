---
schemaVersion: '1.0'
id: TDS-SQL-004
type: design
title: 同会话脚本与展示
domain: SQL
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- FR-SQL-006
references:
- docs/planning/distribution-decisions.md
- docs/planning/distribution-plan.md
---

# TDS-SQL-004 · 同会话脚本与展示

## 接口与执行流程

SqlScriptExecutor 识别注释、引号、转义和语句位置，复用现有解析器和原生委托。输出层独立限行截断，写入不受影响。保留前序结果与失败位置，不模拟跨语句事务。

## 验证边界

- AC-FR-SQL-006-01 由 core/cli/examples 保证。用 -e 和 -f 执行并在中间注入错误，对照四种格式和 quiet，核对会话共享，原生结果与 Spark 一致，首错后写入未执行，已提交结果保留。

3.5 使用 Scala 2.12 和 JDK 11/17，4.1 使用 Scala 2.13 和 JDK 17/21。构建使用 JDK 17。按各 AC 环境分别留证，未实测组合不推定通过。失败保留原包与脱敏诊断，按变更单 CR-RELEASE-001 回退。
