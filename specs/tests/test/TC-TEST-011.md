---
schemaVersion: '1.0'
id: TC-TEST-011
type: test
title: 数据核对
domain: TEST
revision: 1
targetVersion: 1.0.0-dev
status: ACTIVE
verifies:
- AC-TR-TEST-006-03
method: end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-TEST-011 · 数据核对

三入口读取同种子样本。交换两行字段、复制一行并删另一行。核对分桶及列级差异，重复键保留重数。保留原始结果、执行环境和失败原因。
