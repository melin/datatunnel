---
schemaVersion: '1.0'
id: TC-DEV-005
type: test
title: 规格与研发报告一致性
domain: DEV
revision: 1
targetVersion: 1.0.0-dev
status: ACTIVE
method: review
environments:
- host
verifies:
- AC-TR-DEV-005-01
---

# TC-DEV-005 · 规格与研发报告一致性

## 准备

任务完成并记录真实执行结果。使用临时目录或只读检查。

## 步骤与断言

查询阶段进度并重新生成追溯报告。核对进度与任务一致，完成记录可定位，未执行检查不计通过，治理范围独立于产品版本。保存命令及结论。
