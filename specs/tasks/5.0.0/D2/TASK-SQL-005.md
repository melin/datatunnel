---
schemaVersion: '1.0'
id: TASK-SQL-005
type: task
title: 同会话脚本与展示
domain: SQL
revision: 1
targetVersion: 5.0.0
status: IN_REVIEW
size: M
requirements:
- FR-SQL-006
designs:
- TDS-SQL-004
criteria:
- AC-FR-SQL-006-01
dependsOn:
- TASK-CLI-009
workPackage: D2.5
milestone: D2
components:
- core
- cli
- examples
verification:
- end-to-end
---

# TASK-SQL-005 · 同会话脚本与展示

## D2-B 交付

SqlScriptExecutor 识别注释、引号、转义和语句位置，复用现有解析器和原生委托。输出层独立限行截断，写入不受影响。保留前序结果与失败位置，不模拟跨语句事务。

## 回归

- A10 多语句。用 -e 和 -f 执行并在中间注入错误，对照四种格式和 quiet。预期会话共享，原生结果与 Spark 一致，首错后写入未执行，已提交结果保留。
