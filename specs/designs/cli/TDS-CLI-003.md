---
schemaVersion: '1.0'
id: TDS-CLI-003
type: design
title: 插件能力清单
domain: CLI
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- FR-CLI-003
references:
- docs/planning/16-decision-records.md
- docs/planning/13-testing-and-release.md
---

# TDS-CLI-003 · 插件能力清单

## 接口和前置条件

plugins list 依赖 FR-CONN-001。Spark 3.5 / Scala 2.12 和 Spark 4.1 / Scala 2.13 分开核对，不共用运行库。

## 实现与失败处理

复用 ConnectorRegistry 和包清单，按规范名、Spark 线、方向关联验证记录。先校验唯一性再输出，发现插件不代表已认证。无证据显示未验证。仅扫描本地元数据，禁止加载外部连接。

## 验证

- AC-FR-CLI-003-01 以含已安装和条件可用插件的运行包为输入，核对以下结果。按规范名排序输出别名、版本、来源、读写方向及认证状态。
- AC-FR-CLI-003-02 在隔离副本中安装别名冲突插件或移除可选驱动，确认冲突退出非零，缺依赖的方向明确不可用，不借其他版本的认证。恢复原副本后复跑正常路径。
