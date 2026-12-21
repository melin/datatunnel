---
schemaVersion: '1.0'
id: FR-SQL-006
type: functional
title: 同会话脚本与展示
domain: SQL
revision: 1
targetVersion: 5.0.0
feature: FEAT-SQL
approvalStatus: REVIEWING
priority: P0
origin: NEW
sources:
- D2R2Q21
- D2R3Q02
- D2R3Q03
- D2R3Q05
- CR-RELEASE-001
components:
- core
- cli
- examples
dependsOn:
- FR-CLI-008
---

# FR-SQL-006 · 同会话脚本与展示

## 范围

- sql -f/-e 覆盖原生、Connector、DistCp、Export，run 独立接受 JobSQL/JSON。
- 同会话多语句，正确识别引号与注释内分号，首错停止，无全局回滚。
- 原生 SQL 委托 Spark。
- table/json/csv/vertical、默认展示 100 行与截断 50 字符，--quiet 仅影响显示。

### AC-FR-SQL-006-01 多语句

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 临时视图、含分号字符串和注释、历史扩展及尾部写入。

**When** 用 -e 和 -f 执行并在中间注入错误，对照四种格式和 quiet。

**Then** 会话共享，原生结果与 Spark 一致，首错后写入未执行，已提交结果保留。
