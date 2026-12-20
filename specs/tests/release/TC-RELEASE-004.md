---
schemaVersion: '1.0'
id: TC-RELEASE-004
type: test
title: 版本交付清单 · 边界
domain: RELEASE
revision: 1
status: ACTIVE
verifies:
- AC-TR-RELEASE-002-02
method: review
environments:
- host
targetVersion: 5.0.0
---

# TC-RELEASE-004 · 版本交付清单 · 边界

## 准备

候选包、中文文档、测试证据及兼容矩阵。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 任一核心组合缺失或摘要不匹配，记录调用、退出状态和实际输出。
2. 断言：发布结论阻断并列出缺口。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
