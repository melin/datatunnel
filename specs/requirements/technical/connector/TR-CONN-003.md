---
schemaVersion: '1.0'
id: TR-CONN-003
type: technical
title: 插件加载与双端隔离
domain: CONN
revision: 1
targetVersion: 5.0.0
feature: FEAT-CONN
approvalStatus: REVIEWING
priority: P0
origin: NEW
sources:
- D2R3Q11
- D2R3Q12
- D2R3Q15
- D2R4Q14
- D2R4Q15
- D2R5Q08
- CR-RELEASE-001
components:
- connectors
- core
- cli
dependsOn:
- FR-CONN-004
---

# TR-CONN-003 · 插件加载与双端隔离

## 范围

- 独立插件加载与旧适配桥接，覆盖 Driver 和 Executor。
- Java/Spark/Scala/Hadoop/API/SDK/日志父优先，私有依赖子优先，JDBC 驱动独立。
- 按需加载插件。
- 兼容 Bee 与 ConnectorProvider SPI。
- DATATUNNEL_CONNECTORS_DIR、DATATUNNEL_DRIVERS_DIR 和属性配置，重复拒绝。
- L1 按需目录，L2 实际冲突独立加载，L3 需独立进程的危险组合直接阻断。

### AC-TR-CONN-003-01 类冲突

```yaml
required: true
verification: [integration]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 双 SPI、重复别名、冲突私有库、公共 ABI 冲突和未选插件。

**When** 在两端记录实际类来源并执行读写。

**Then** 私有版本互不污染，未选库未加载，别名与公共 ABI 冲突、须进程隔离的组合均拒绝。
