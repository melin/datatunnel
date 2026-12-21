---
schemaVersion: '1.0'
id: FR-CLI-007
type: functional
title: 本地首跑、驱动诊断与凭据保护
domain: CLI
revision: 1
targetVersion: 5.0.0
feature: FEAT-CLI
approvalStatus: REVIEWING
priority: P0
origin: NEW
sources:
- D2R2Q13
- D2R2Q20
- D2R3Q21
- D2R4Q05
- D2R5Q20
- CR-RELEASE-001
components:
- cli
- core
- examples
- assembly
dependsOn:
- FR-CLI-006
---

# FR-CLI-007 · 本地首跑、驱动诊断与凭据保护

## 范围

- 外置驱动缺失或重复给出诊断，禁止自动下载。
- 解压后 doctor 与 sql -f examples/sql/quick-start.sql 验证 id=1、金额 10.20。
- doctor --verbose --format json/table --connector 不连库，指定驱动缺失失败，其余可选项告警。
- 官方组件锁定 SHA，用户驱动记录来源、版本、冲突并可选锁定。
- A 优先交付 Java CLI、外置 Spark、JDBC H2 和无 Python 文档，B 扩展 SQL 和插件，C 集群。

### AC-FR-CLI-007-01 文件首跑

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 只读安装和可写临时目录。

**When** 执行 doctor 及 sql -f examples/sql/quick-start.sql。

**Then** 不改安装目录，结果含 id=1 和十进制 10.20。

### AC-FR-CLI-007-02 驱动诊断

```yaml
required: true
verification: [integration]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 外置 JDBC 驱动依次缺失、重复、校验错误和正确。

**When** 执行默认与指定连接器的 doctor 并检查网络。

**Then** 可选缺失告警，指定缺失、冲突或锁不符报错，正常可用，不连库也不下载。

### AC-FR-CLI-007-03 本地同步

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 隔离 H2 源和空目标，含空值与小数。

**When** 验证、解释、执行并按主键逐列比较，再制造主键冲突。

**Then** 预检零写入，行数、类型和值一致，冲突明确失败且不重复追加。

### AC-FR-CLI-007-04 基础脱敏

```yaml
required: true
verification: [integration]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 唯一哨兵凭据和缺失绑定。

**When** 走正常及异常路径，检查参数、报告、日志、计划、UI 和执行端输出。

**Then** 所有观测面无明文，缺失引用提交前失败。
