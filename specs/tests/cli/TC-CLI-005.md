---
schemaVersion: '1.0'
id: TC-CLI-005
type: test
title: 发行版本识别
domain: CLI
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-FR-CLI-004-01
- AC-FR-CLI-004-02
method: end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-CLI-005 · 发行版本识别

## 准备

两条运行线同一提交生成的包。记录构件、提交、Spark 和 JDK 身份。

## 执行与断言

1. 执行 version，确认输出产品版本、提交、Spark 和 Scala 版本以及当前 Java 版本，与清单一致。
2. 分别移除清单或交换两条线的清单，确认返回非零并指出缺失或冲突，不猜测构建身份。
3. 归档两个场景各自的退出状态、脱敏日志和清单差异，恢复副本。
