---
schemaVersion: '1.0'
id: TASK-SQL-002
type: task
title: 字符串变换
domain: SQL
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M3
workPackage: M3.1
requirements:
- FR-SQL-002
designs:
- TDS-SQL-001
dependsOn:
- TASK-SQL-001
criteria:
- AC-FR-SQL-002-01
- AC-FR-SQL-002-02
components:
- core
- common
verification:
- integration
completion:
  commit: 8a06f711f2c646eb5fc74e285781e06ee63b69c8
  report: specs/reports/5.0.0/M3/TASK-SQL-002.md
  expected: 执行历史 TRANSFORM，核对返回过滤结果且不叠加自动列映射。缺少源视图名称，核对写目标前给出兼容诊断
  actual: 旧包复现 transform view leaked。Replay 的带引号过滤保留 kept=1，不追加映射。原有两处 TRANSFORM 视图均已清理，缺失名称时提前拒绝且无输出
---

# TASK-SQL-002 · 字符串变换

## 交付目标

迁移语法。落实字符串变换，起始检查范围为 `core`。ANTLR4 处理外层命令，保留 token 原始位置；识别历史 CTE 后委托 Spark 解析查询。

## 实施边界

在隔离环境准备显式 sourceTempView 和带引号的过滤条件。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。区分普通 WITH 和扩展前缀，避免捕获全部语法异常后错误回退。不改变无关通路的兼容语义。

## 验收与交付

1. 执行历史 TRANSFORM，核对返回过滤结果且不叠加自动列映射。
2. 缺少源视图名称，核对写目标前给出兼容诊断。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
