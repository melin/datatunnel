---
schemaVersion: '1.0'
id: TC-CLI-004
type: test
title: 插件能力清单
domain: CLI
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-FR-CLI-003-01
- AC-FR-CLI-003-02
method: end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-CLI-004 · 插件能力清单

## 准备

含已安装和条件可用插件的运行包。记录构件、提交、Spark 和 JDK 身份。

## 执行与断言

1. 执行 plugins list，确认按规范名排序输出别名、版本、来源、读写方向及认证状态。
2. 分别安装别名冲突插件或移除可选驱动，确认冲突退出非零，缺依赖的方向明确不可用，不借其他版本的认证。
3. 归档两个场景各自的退出状态、脱敏日志和清单差异，恢复副本。
