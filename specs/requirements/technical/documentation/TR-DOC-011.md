---
schemaVersion: '1.0'
id: TR-DOC-011
type: technical
title: 独立手册工程化
domain: DOC
revision: 1
targetVersion: 5.0.0
feature: FEAT-DOC
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- DOC11
components:
- dev/docs
- .github/workflows
dependsOn: []
---

# TR-DOC-011 · 独立手册工程化

## 范围

面向独立用户手册，沿用双 Spark 运行线的现有说明，不修改执行语义。

### AC-TR-DOC-011-01 构建与发布隔离

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 网站 PR、主干推送或手动重跑。

**When** 验证构建、测试及发布权限。

**Then** PR 无写权限，测试失败或未启用发布时不得部署。仅授权的 main 发布已测试的同一构件。

### AC-TR-DOC-011-02 全站回归

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 包含现有两版的静态站点。

**When** 核对站内页面、资源和锚点并执行浏览器测试。

**Then** 断链必须失败。验证中文搜索命中、版本切换、缺页回退及 320 至 1280 像素布局。

### AC-TR-DOC-011-03 唯一内容来源

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 独立网站检出。

**When** 删除旧导入入口后单独构建。

**Then** 网站仅依赖自身内容与锁定依赖。产品仓库不恢复手册副本。

### AC-TR-DOC-011-04 生成段增量更新

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 产品示例或连接器元数据改变。

**When** 将生成内容和源码引用同步至网站开发版。

**Then** 已存在的手写段、无关页及历史版不变，重复执行无差异，生成标记损坏时失败。

### AC-TR-DOC-011-05 跨库草稿

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 同仓产品短分支含已提交的文档输入变更。

**When** 从已审查的工作流发起同步。

**Then** 变更生成网站草稿 PR，空差异不提交，重复请求不重复创建。禁止对 fork 暴露写权限，不得回写产品主干。

### AC-TR-DOC-011-06 版本冻结

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 产品版本与源提交已明确。

**When** 在网站工作副本归档开发版并重建。

**Then** 保留页面路径和来源。已有归档不可覆盖，创建归档不更改默认版，不打标签或发布。
