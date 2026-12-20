---
schemaVersion: '1.0'
id: TC-DEV-002
type: test
title: Git 提交关联需求
domain: DEV
revision: 1
targetVersion: 1.0.0-dev
status: ACTIVE
method: unit
environments:
- host
verifies:
- AC-TR-DEV-002-01
---

# TC-DEV-002 · Git 提交关联需求

## 准备

新增提交及其对应文件树。使用临时目录或只读检查。

## 步骤与断言

校验标题、Refs 和实现关联。核对有效关联通过，缺失、虚构、跨需求或未就绪的实现提交失败，同次新建规格可引用。保存命令及结论。
