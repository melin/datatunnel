---
schemaVersion: '1.0'
id: TC-SDK-003
type: test
title: 参数元数据导出 · 主路径
domain: SDK
revision: 1
status: ACTIVE
verifies:
- AC-FR-SDK-001-01
method: unit
environments:
- host
targetVersion: 5.0.0
---

# TC-SDK-003 · 参数元数据导出 · 主路径

## 准备

含必填、枚举、条件项和敏感项的插件。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 生成 HELP、JSON Schema、中文参数表，记录调用、退出状态和实际输出。
2. 断言：类型、默认值、约束和方向一致且敏感值不展示。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
