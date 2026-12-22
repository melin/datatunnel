---
schemaVersion: '1.0'
id: CR-RELEASE-001
type: change
title: 用户发行包布局与启动协议迁移
domain: RELEASE
revision: 1
targetVersion: 5.0.0
status: IMPLEMENTED
level: L3
affects:
- TR-RELEASE-001
- TR-RELEASE-003
- FR-CLI-001
- FR-CLI-002
- FR-CLI-003
- FR-CLI-004
- FR-CLI-005
- TR-BUILD-003
- TR-TEST-003
- TR-DOC-002
- TR-DOC-006
- TR-DOC-007
- FR-CONN-001
---

# CR-RELEASE-001 · 用户发行包布局与启动协议迁移

## 原语义和变更理由

当前 assembly 已能打包，但 bin/datatunnel 依赖 Python，用户还需执行 Python 安装与验证。移除此入口会影响调度脚本、相对路径及离线部署。

## 新语义

按 [D2 计划](../../../docs/planning/distribution-plan.md) 在 5.0.0-SNAPSHOT 采用标准包、外置 Spark 和 Java CLI。替代用户安装步骤与包内布局。旧版 Python 仅用于内部差分，既有 JSON、退出码、摘要、SQL、SDK 与提交安全要求继续有效。

## 影响范围与历史证据

双线均须重新构建、差分、验证和审计。旧候选的证据只适用于原摘要。旧配置、插件、驱动和连接引用逐项映射，不跨 Scala 线复制。保留原需求与验收记录。

## 迁移回退方案

窗口从 D2-A 候选开始，到 D2-C 回退演练并经独立发布决策后再结束。旧目录与配置快照只读保留，新包并排部署。暂停调度，清点在途任务、主键与提交状态，试跑后切换 current。异常时先核对落库结果，未知则冻结写入，确认后还原目录指针和配置，不自动撤销业务数据或重放追加。

## 评审记录

五轮产品方向已采纳，产品已明确批准全部 D2 需求、技术设计、验收标准及本变更单。先实施 D2-A，后续阶段按合并与验证顺序推进。

## Q1 实施复核

[D2 交付记录](../../reports/5.0.0/D2/) 中 TASK-BUILD-005/006、TASK-CLI-007、TASK-TEST-005 和 TASK-DOC-010 已覆盖构建、启动、回归及迁移说明。结合[主干检查](https://github.com/melin/datatunnel/actions/runs/50926107197) 登记已实施。保留旧入口迁移窗口、独立发布审批和未完成的真实环境验证。
