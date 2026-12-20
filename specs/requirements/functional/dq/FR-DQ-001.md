---
schemaVersion: '1.0'
id: FR-DQ-001
type: functional
title: 脏数据隔离与阈值
domain: DQ
revision: 1
feature: FEAT-DQ
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.1.0
origin: NEW
sources:
- Q37
- Q38
dependsOn: []
components:
- core
---

# FR-DQ-001 · 脏数据隔离与阈值

## 使用场景与规则

输入含两条非法金额且允许隔离一条。设置 REDIRECT 和数量上限后写入暂存时，超过上限阻止发布并保留隔离记录。隔离目标不可写或连接断开时，任务失败，不当作可跳过的行级错误。

## 范围

适用于 5.1.0 的数据质量。结果未知时阻断接管，旧令牌不得覆盖新状态。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-DQ-001-01 设置 REDIRECT 和数量上限后写入暂存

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

**Given** 输入含两条非法金额且允许隔离一条。

**When** 设置 REDIRECT 和数量上限后写入暂存。

**Then** 超过上限阻止发布并保留隔离记录。

### AC-FR-DQ-001-02 隔离目标不可写或连接断开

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

**Given** 输入含两条非法金额且允许隔离一条。

**When** 隔离目标不可写或连接断开。

**Then** 任务失败，不当作可跳过的行级错误。
