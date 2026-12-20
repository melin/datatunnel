---
schemaVersion: '1.0'
id: FR-JOB-003
type: functional
title: 作业参数作用域
domain: JOB
revision: 1
feature: FEAT-JOB
approvalStatus: APPROVED
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q53
- Q55
dependsOn: []
components:
- sdk
- api
- common
---

# FR-JOB-003 · 作业参数作用域

## 使用场景与规则

作业重试、源并发和目标批次同时设置。规范化任务配置时，三个作用域独立保存且 jobId 位于顶层。新语法同作用域存在冲突参数时，指出冲突字段及来源。

## 范围

适用于 5.0.0 的作业模型。同作用域冲突在绑定前定位，旧覆盖语义先走兼容检查。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-JOB-003-01 规范化任务配置

```yaml
required: true
verification:
- unit
environments:
- host
```

**Given** 作业重试、源并发和目标批次同时设置。

**When** 规范化任务配置。

**Then** 三个作用域独立保存且 jobId 位于顶层。

### AC-FR-JOB-003-02 新语法同作用域存在冲突参数

```yaml
required: true
verification:
- unit
environments:
- host
```

**Given** 作业重试、源并发和目标批次同时设置。

**When** 新语法同作用域存在冲突参数。

**Then** 指出冲突字段及来源。
