---
schemaVersion: '1.0'
id: TC-TEST-009
type: test
title: 场景选择与门禁
domain: TEST
revision: 1
targetVersion: 1.0.0-dev
status: ACTIVE
verifies:
- AC-TR-TEST-006-01
method: unit
environments:
- host
---

# TC-TEST-009 · 场景选择与门禁

四类路径逐一变更，分别注入漏项、重复、取消、失败和旧 SHA。比较预期清单及退出码。保留原始结果、执行环境和失败原因。
