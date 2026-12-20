---
schemaVersion: '1.0'
id: TDS-CLI-005
type: design
title: 分环境配置
domain: CLI
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- FR-CLI-005
references:
- docs/planning/16-decision-records.md
- docs/planning/13-testing-and-release.md
---

# TDS-CLI-005 · 分环境配置

## 接口和前置条件

run / validate / explain --profile 依赖 FR-CLI-001。Spark 3.5 / Scala 2.12 和 Spark 4.1 / Scala 2.13 分开核对，不共用运行库。

## 实现与失败处理

按默认值、公共配置、单个环境、显式参数依次合并，保留键来源。仅允许三种固定环境名，未指定沿用原入口。凭据只解析所选环境引用，不允许参数改写凭据或目标绑定。提交前冻结配置摘要。

## 验证

- AC-FR-CLI-005-01 以公共配置和独立 dev、test、prod 配置文件为输入，核对以下结果。只叠加显式选择的一层，命令行允许覆盖的参数优先，三个命令解析一致。
- AC-FR-CLI-005-02 在隔离副本中指定未知环境、缺少引用或重复键，确认提交前失败，不跨环境回退，不回显敏感值。恢复原副本后复跑正常路径。
