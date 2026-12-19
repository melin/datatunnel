---
schemaVersion: '1.0'
id: TC-CONN-001
type: test
title: 发行能力盘点 · 主路径
domain: CONN
revision: 1
status: ACTIVE
verifies:
- AC-TR-CONN-001-01
method: review
environments:
- host
targetVersion: 5.0.0
---

# TC-CONN-001 · 发行能力盘点 · 主路径

## 准备

同一版本的 README、SPI 与发行包。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 按标识和方向生成差异清单，记录调用、退出状态和实际输出。
2. 断言：能分辨声明、已注册和已实测三种事实。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
