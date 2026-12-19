---
schemaVersion: '1.0'
id: TC-SDK-004
type: test
title: 参数元数据导出 · 边界
domain: SDK
revision: 1
status: ACTIVE
verifies:
- AC-FR-SDK-001-02
method: unit
environments:
- host
targetVersion: 5.0.0
---

# TC-SDK-004 · 参数元数据导出 · 边界

## 准备

含必填、枚举、条件项和敏感项的插件。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 提交非法枚举项，记录调用、退出状态和实际输出。
2. 断言：校验结果与公开元数据一致。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
