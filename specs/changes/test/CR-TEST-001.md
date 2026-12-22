---
schemaVersion: '1.0'
id: CR-TEST-001
type: change
title: 取消夜间批次，仅按需执行候选完整矩阵
domain: TEST
revision: 1
targetVersion: 1.0.0-dev
status: IMPLEMENTED
level: L2
affects:
- TR-TEST-006
---

# CR-TEST-001 · 取消夜间批次，仅按需执行候选完整矩阵

## 原语义和变更理由

夜间和候选使用同一套 64 项，定时运行重复消耗资源。产品明确取消夜间测试。

## 新语义

完整矩阵只在 master 手动发起候选验证。同仓 PR 保留无服务回放。禁止定时和手动夜间入口。

## 影响范围与历史证据

TDS-TEST-004 修订 2，TASK-TEST-011 替代 TASK-TEST-010 的触发策略。保留旧版演练记录。FRS、AC、TC、运行组合和原合并门禁不变。

## 迁移回退方案

原调度尚未进入主干，无在线迁移。回退时撤下候选工作流，不恢复定时触发。

## 评审记录

依据产品在 PR #25 合并前明确提出的不需要夜间测试，收窄触发范围。
