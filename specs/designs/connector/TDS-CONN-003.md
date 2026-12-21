---
schemaVersion: '1.0'
id: TDS-CONN-003
type: design
title: 离线插件与单活版本
domain: CONN
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- FR-CONN-004
references:
- docs/planning/distribution-decisions.md
- docs/planning/distribution-plan.md
---

# TDS-CONN-003 · 离线插件与单活版本

## 接口与执行流程

ZIP 按物理模块生成，描述与 SPI 双向核对。拒绝绝对路径、穿越、链接及重复条目。文件锁内同盘暂存并原子替换 active.json，失败保持旧指针，禁止移除在用版本。启动冻结所选路径与摘要。

## 验证边界

- AC-FR-CONN-004-01 由 connectors/cli/assembly 保证。离线安装、核验、切换、并发激活、回退和移除，切换前注入中断，核对新任务只见一个活动版本，运行任务不变，非法输入无越界写入，中断保留旧版本。

3.5 使用 Scala 2.12 和 JDK 11/17，4.1 使用 Scala 2.13 和 JDK 17/21。构建使用 JDK 17。按各 AC 环境分别留证，未实测组合不推定通过。失败保留原包与脱敏诊断，按变更单 CR-RELEASE-001 回退。
