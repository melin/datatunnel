---
schemaVersion: '1.0'
id: TASK-CLI-004
type: task
title: 插件能力清单
domain: CLI
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- FR-CLI-003
designs:
- TDS-CLI-003
criteria:
- AC-FR-CLI-003-01
- AC-FR-CLI-003-02
dependsOn:
- TASK-CLI-001
workPackage: M6.1
milestone: M6
components:
- assembly
verification:
- end-to-end
completion:
  commit: 165edfec5a5a763c677d162c8ef6142bffc7feb6
  report: specs/reports/5.0.0/M6/TASK-CLI-004.md
  expected: 按规范名排序输出别名、版本、来源、读写方向及认证状态。另需安装别名冲突插件或移除可选驱动，确认冲突退出非零，缺依赖的方向明确不可用，不借其他版本的认证
  actual: 四组各验证单向 sample、log 和 MySQL 方向，缺少驱动显示 MISSING_DRIVER，别名冲突非零退出
---

# TASK-CLI-004 · 插件能力清单

## 交付

实现 plugins list 并提供可重放测试。复用 ConnectorRegistry 和包清单，按规范名、Spark 线、方向关联验证记录。先校验唯一性再输出，发现插件不代表已认证。无证据显示未验证。仅扫描本地元数据，禁止加载外部连接。

## 验收

按规范名排序输出别名、版本、来源、读写方向及认证状态。另需安装别名冲突插件或移除可选驱动，确认冲突退出非零，缺依赖的方向明确不可用，不借其他版本的认证。保存摘要与脱敏输出。
