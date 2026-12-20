---
schemaVersion: '1.0'
id: TC-TEST-002
type: test
title: 历史语料冻结 · 边界
domain: TEST
revision: 1
status: ACTIVE
verifies:
- AC-TR-TEST-001-02
method: review
environments:
- host
targetVersion: 5.0.0
---

# TC-TEST-002 · 历史语料冻结 · 边界

## 准备

README、doc 与脱敏 examples。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 遇到含实际凭据的样本，记录调用、退出状态和实际输出。
2. 断言：入库样本只保留引用且仍可替换重放。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
