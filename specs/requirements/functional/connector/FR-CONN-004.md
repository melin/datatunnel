---
schemaVersion: '1.0'
id: FR-CONN-004
type: functional
title: 离线插件与单活版本
domain: CONN
revision: 1
targetVersion: 5.0.0
feature: FEAT-CONN
approvalStatus: REVIEWING
priority: P0
origin: NEW
sources:
- D2R2Q10
- D2R2Q11
- D2R2Q12
- D2R3Q13
- D2R3Q14
- D2R4Q11
- D2R4Q12
- D2R4Q13
- CR-RELEASE-001
components:
- connectors
- cli
- assembly
dependsOn:
- TR-TEST-004
---

# FR-CONN-004 · 离线插件与单活版本

## 范围

- 按物理模块隔离私有 lib，别名共享。
- 基础 JDBC、Hive/Spark、Log、HDFS、S3，Kafka、FTP、MongoDB、Redshift、湖仓、OLAP 等可选，按实测保留历史覆盖。
- -pl connectors/kafka -am 独立 ZIP，带许可允许的私有依赖、描述、版本、校验值，排除 Core/Spark/Scala。
- 生成 connector.json 并比对 SPI。
- 离线 plugins list/info/install/verify/remove，安全解压、失败回退、不热替换。
- 插件独立版本与兼容范围。
- 多版本共存，active.json 单活，plugins activate/rollback/versions，运行任务固化快照。
- 离线暂存、校验、加锁、原子切换，失败保留旧版本。

### AC-FR-CONN-004-01 插件生命周期

```yaml
required: true
verification: [integration]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 两个兼容版本、损坏包、越界包和运行中任务。

**When** 离线安装、核验、切换、并发激活、回退和移除，切换前注入中断。

**Then** 新任务只见一个活动版本，运行任务不变，非法输入无越界写入，中断保留旧版本。
