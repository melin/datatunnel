---
schemaVersion: '1.0'
id: TASK-SQL-001
type: task
title: 旧语法解析
domain: SQL
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M3
workPackage: M3.1
requirements:
- FR-SQL-001
designs:
- TDS-SQL-001
dependsOn: []
criteria:
- AC-FR-SQL-001-01
- AC-FR-SQL-001-02
components:
- core
- common
verification:
- integration
completion:
  commit: f61c57bb4097a0ba368757519157b1db5d67ce1c
  report: specs/reports/5.0.0/M3/TASK-SQL-001.md
  expected: 解析并执行旧 SOURCE 与 SINK，核对等价投影及错误位置与语料一致。扩展语句中缺少右括号，核对报告扩展语法位置，不回退掩盖错误
  actual: M2 的注释用例从 AS 开始截断。修复后 Replay 六例全部匹配，含注释和嵌套 WITH 返回 key_id=7，缺右括号定位第 3 行第 30 列（从零计列）
---

# TASK-SQL-001 · 旧语法解析

## 交付目标

迁移语法。落实旧语法解析，起始检查范围为 `core`。ANTLR4 处理外层命令，保留 token 原始位置；识别历史 CTE 后委托 Spark 解析查询。

## 实施边界

在隔离环境准备带注释和嵌套 WITH 的 DATATUNNEL 语句。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。区分普通 WITH 和扩展前缀，避免捕获全部语法异常后错误回退。不改变无关通路的兼容语义。

## 验收与交付

1. 解析并执行旧 SOURCE 与 SINK，核对等价投影及错误位置与语料一致。
2. 扩展语句中缺少右括号，核对报告扩展语法位置，不回退掩盖错误。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
