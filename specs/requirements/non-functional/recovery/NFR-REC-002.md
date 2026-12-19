---
schemaVersion: '1.0'
id: NFR-REC-002
type: non-functional
title: 保障等级与删除边界
domain: REC
revision: 1
feature: FEAT-REC
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.1.0
origin: NEW
sources:
- Q24
- Q29
- Q73
dependsOn: []
components:
- core
---

# NFR-REC-002 · 保障等级与删除边界

## 使用场景与规则

声明按键幂等且配置物理删除保护比例。重放同一固定窗口时，最终键值等价且记录实际保障，不推断全局事务。删除范围不完整或比例超限时，未执行物理删除，明确拒绝并给出范围。

## 范围

适用于 5.1.0 的失败恢复。核对或版本复检失败保留旧表，无法确认发布则按提交键核实。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-NFR-REC-002-01 重放同一固定窗口

```yaml
required: true
verification:
- fault-injection
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 声明按键幂等且配置物理删除保护比例。

**When** 重放同一固定窗口。

**Then** 最终键值等价且记录实际保障，不推断全局事务。

### AC-NFR-REC-002-02 删除范围不完整或比例超限

```yaml
required: true
verification:
- fault-injection
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 声明按键幂等且配置物理删除保护比例。

**When** 删除范围不完整或比例超限。

**Then** 未执行物理删除，明确拒绝并给出范围。
