---
schemaVersion: '1.0'
id: TC-DEV-001
type: test
title: FRS 任务流转与追溯
domain: DEV
revision: 1
targetVersion: 1.0.0-dev
status: ACTIVE
method: unit
environments:
- host
verifies:
- AC-TR-DEV-001-01
---

# TC-DEV-001 · FRS 任务流转与追溯

## 准备

任务前置关系和状态已登记。使用临时目录或只读检查。

## 步骤与断言

开始、送审、阻断、解除或完成任务。核对只接受合法转换，完成时校验实现提交和报告，拒绝无效引用且保留原文件。保存命令及结论。
