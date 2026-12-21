---
schemaVersion: '1.0'
id: TR-SPARK-005
type: technical
title: 外置 Spark 校验与提交
domain: SPARK
revision: 1
targetVersion: 5.0.0
feature: FEAT-SPARK
approvalStatus: REVIEWING
priority: P0
origin: NEW
sources:
- D2R2Q07
- D2R3Q06
- D2R3Q08
- D2R3Q09
- D2R3Q10
- D2R4Q02
- D2R4Q03
- CR-RELEASE-001
components:
- core
- assembly
- cli
dependsOn:
- TR-BUILD-004
---

# TR-SPARK-005 · 外置 Spark 校验与提交

## 范围

- 外置 SPARK_HOME、Spark、Scala、Hadoop 与 JDK，识别 JAVA_HOME、DATATUNNEL_HOME 和 PATH。
- 使用官方 spark-submit。
- 支持 master、deploy-mode、queue、name、driver-memory、executor-memory、executor-cores、num-executors、conf、jars、files，保护入口类。
- 默认 local[2]。
- 支持直接 spark-submit、CLI、SDK 入口。
- 同线补丁经检查允许，未认证组合警告。
- 默认 compatible，生产推荐 strict 精确版本；运行线、Scala 二进制、JDK、API、重复或变更的核心 ABI 不符拒绝。

### AC-TR-SPARK-005-01 运行线预检

```yaml
required: true
verification: [integration]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 同线认证、未认证补丁、异线 Scala、缺 API、重复核心及错误 JDK 样本。

**When** 分别以 compatible、strict 预检并对合法环境提交 local[2]。

**Then** 认证组合可运行，兼容补丁仅默认模式告警放行，其他不兼容组合均在提交前被拒。
