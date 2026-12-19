---
schemaVersion: '1.0'
id: TC-DEV-004
type: test
title: 研发质量门禁
domain: DEV
revision: 1
targetVersion: 1.0.0-dev
status: ACTIVE
method: integration
environments:
- host
verifies:
- AC-TR-DEV-004-01
---

# TC-DEV-004 · 研发质量门禁

## 准备

本地暂存区或拉取请求中的新增提交。使用临时目录或只读检查。

## 步骤与断言

执行仓库钩子和持续集成检查。核对拒绝无效提交与规格，保留已有钩子，检查失败以非零状态退出。保存命令及结论。
