---
schemaVersion: '1.0'
id: TR-RELEASE-002
type: technical
title: 版本交付清单
domain: RELEASE
revision: 1
feature: FEAT-RELEASE
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q86
- Q91
- Q95
dependsOn: []
components:
- assembly
---

# TR-RELEASE-002 · 版本交付清单

## 使用场景与规则

候选包、中文文档、测试证据及兼容矩阵。按声明能力逐项核对构件身份时，支持范围与已验证组合相同，例外附批准依据。任一核心组合缺失或摘要不匹配时，发布结论阻断并列出缺口。

## 范围

适用于 5.0.0 的版本发布。阻断项不清零不得发布，未执行的第三方组合单列。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-TR-RELEASE-002-01 按声明能力逐项核对构件身份

```yaml
required: true
verification:
- review
environments:
- host
```

**Given** 候选包、中文文档、测试证据及兼容矩阵。

**When** 按声明能力逐项核对构件身份。

**Then** 支持范围与已验证组合相同，例外附批准依据。

### AC-TR-RELEASE-002-02 任一核心组合缺失或摘要不匹配

```yaml
required: true
verification:
- review
environments:
- host
```

**Given** 候选包、中文文档、测试证据及兼容矩阵。

**When** 任一核心组合缺失或摘要不匹配。

**Then** 发布结论阻断并列出缺口。
