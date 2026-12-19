---
schemaVersion: '1.0'
id: TR-JDBC-001
type: technical
title: 方言注册与驱动分发
domain: JDBC
revision: 1
feature: FEAT-JDBC
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q43
- Q47
dependsOn: []
components:
- connectors/jdbc
- common
---

# TR-JDBC-001 · 方言注册与驱动分发

## 使用场景与规则

外置驱动、两个执行节点及带保留字的字段。通过 Dialect SPI 查询元数据并读写时，两端驱动一致，标识符正确引用。驱动缺失或 Scala 构件冲突时，预检报告缺失组件，不部分启动。

## 范围

适用于 5.0.0 的数据库。提交前拒绝二进制冲突，关闭连接后释放驱动资源。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-TR-JDBC-001-01 通过 Dialect SPI 查询元数据并读写

```yaml
required: true
verification:
- integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 外置驱动、两个执行节点及带保留字的字段。

**When** 通过 Dialect SPI 查询元数据并读写。

**Then** 两端驱动一致，标识符正确引用。

### AC-TR-JDBC-001-02 驱动缺失或 Scala 构件冲突

```yaml
required: true
verification:
- integration
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 外置驱动、两个执行节点及带保留字的字段。

**When** 驱动缺失或 Scala 构件冲突。

**Then** 预检报告缺失组件，不部分启动。
