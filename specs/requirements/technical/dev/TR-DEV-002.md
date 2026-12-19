---
schemaVersion: '1.0'
id: TR-DEV-002
type: technical
title: Git 提交关联需求
domain: DEV
revision: 1
targetVersion: 1.0.0-dev
feature: FEAT-DEV
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- DEV2
components:
- tools/requirements
dependsOn: []
---

# TR-DEV-002 · Git 提交关联需求

## 范围

新增提交及其对应文件树。适用于本仓库，禁止修改已发布历史或自动发布。

### AC-TR-DEV-002-01 Git 提交关联需求

```yaml
required: true
verification:
- unit
environments:
- host
```

**Given** 新增提交及其对应文件树。

**When** 校验标题、Refs 和实现关联。

**Then** 有效关联通过，缺失、虚构、跨需求或未就绪的实现提交失败，同次新建规格可引用。
