---
schemaVersion: '1.0'
id: FR-SDK-001
type: functional
title: 参数元数据导出
domain: SDK
revision: 1
feature: FEAT-SDK
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q48
- Q49
dependsOn: []
components:
- api
---

# FR-SDK-001 · 参数元数据导出

## 使用场景与规则

含必填、枚举、条件项和敏感项的插件。生成 HELP、JSON Schema、中文参数表时，类型、默认值、约束和方向一致且敏感值不展示。提交非法枚举项时，校验结果与公开元数据一致。

## 范围

适用于 5.0.0 的开发接口。空白环境安装，错误描述和缺依赖必须可诊断。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-SDK-001-01 生成 HELP、JSON Schema、中文参数表

```yaml
required: true
verification:
- unit
environments:
- host
```

**Given** 含必填、枚举、条件项和敏感项的插件。

**When** 生成 HELP、JSON Schema、中文参数表。

**Then** 类型、默认值、约束和方向一致且敏感值不展示。

### AC-FR-SDK-001-02 提交非法枚举项

```yaml
required: true
verification:
- unit
environments:
- host
```

**Given** 含必填、枚举、条件项和敏感项的插件。

**When** 提交非法枚举项。

**Then** 校验结果与公开元数据一致。
