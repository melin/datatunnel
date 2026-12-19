---
schemaVersion: '1.0'
id: TR-TEST-003
type: technical
title: CI 隔离运行
domain: TEST
revision: 1
feature: FEAT-TEST
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q84
- Q91
dependsOn: []
components:
- core
---

# TR-TEST-003 · CI 隔离运行

## 使用场景与规则

两个独立工作目录。串行及并行执行构建矩阵时，没有跨线缓存覆盖且附测试结果。其中一个构建命令失败时，流水线返回失败并保留该组合日志。

## 范围

适用于 5.0.0 的测试体系。记录 driver 和 executor 的构件标识，缺环境不能借用其他组合结果。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-TR-TEST-003-01 串行及并行执行构建矩阵

```yaml
required: true
verification:
- build
environments:
- host
```

**Given** 两个独立工作目录。

**When** 串行及并行执行构建矩阵。

**Then** 没有跨线缓存覆盖且附测试结果。

### AC-TR-TEST-003-02 其中一个构建命令失败

```yaml
required: true
verification:
- build
environments:
- host
```

**Given** 两个独立工作目录。

**When** 其中一个构建命令失败。

**Then** 流水线返回失败并保留该组合日志。
