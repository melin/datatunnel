---
schemaVersion: '1.0'
id: FR-SPARK-001
type: functional
title: 集群提交与可观察状态
domain: SPARK
revision: 1
targetVersion: 5.0.0
feature: FEAT-SPARK
approvalStatus: REVIEWING
priority: P1
origin: NEW
sources:
- D2R3Q07
- D2R4Q04
- D2R4Q16
- D2R4Q17
- D2R4Q18
- D2R4Q19
- CR-RELEASE-001
components:
- cli
- core
- docs/deployment
dependsOn:
- FR-CLI-009
---

# FR-SPARK-001 · 集群提交与可观察状态

## 范围

- local 优先，Standalone、YARN client P1，Kubernetes 参考 P2。
- 继承 HADOOP_CONF_DIR 与 YARN_CONF_DIR，Apache、CDH/CDP、EMR 不笼统承诺。
- 区分 Client 和 Cluster，提交成功不代表执行成功。
- 资源清单配合 --jars、--files，双端核验。
- status/cancel --application-id 仅开放可靠后端。
- 不建设 Server、数据库或调度器。

### AC-FR-SPARK-001-01 Standalone

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 隔离 Standalone 和外置插件。

**When** 在 client 运行并注入一端缺少资源。

**Then** 双端一致时结果可核对，缺失时明确失败。

### AC-FR-SPARK-001-02 YARN

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 独立队列和 Hadoop 配置。

**When** 执行 client 任务，测试查询、取消和状态丢失。

**Then** 按能力返回真实状态，不能确认时不报执行成功或重提。

### AC-FR-SPARK-001-03 Kubernetes

```yaml
required: true
verification: [review]
environments: [host]
```

**Given** 容器路径、挂载和权限说明。

**When** 评审参考配置中的资源与状态限制。

**Then** 清楚标记仅参考，不计入真实集群认证。
