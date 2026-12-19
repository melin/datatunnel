---
schemaVersion: '1.0'
id: TC-CONN-002
type: test
title: 发行能力盘点 · 边界
domain: CONN
revision: 1
status: ACTIVE
verifies:
- AC-TR-CONN-001-02
method: review
environments:
- host
targetVersion: 5.0.0
---

# TC-CONN-002 · 发行能力盘点 · 边界

## 准备

同一版本的 README、SPI 与发行包。保存运行前输入、环境标识和可比较的目标快照，写操作使用隔离目标。

## 步骤与断言

1. 声明有写入而安装包仅含读取，记录调用、退出状态和实际输出。
2. 断言：该写入标为缺口并附包名。
3. 保留差异和原始报告位置。故障后复核外部副作用，确认无恢复引用再回收测试资源。
