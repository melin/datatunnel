---
schemaVersion: '1.0'
id: TDS-CLI-004
type: design
title: 发行版本识别
domain: CLI
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- FR-CLI-004
references:
- docs/planning/16-decision-records.md
- docs/planning/13-testing-and-release.md
---

# TDS-CLI-004 · 发行版本识别

## 接口和前置条件

version 依赖 TR-RELEASE-001。Spark 3.5 / Scala 2.12 和 Spark 4.1 / Scala 2.13 分开核对，不共用运行库。

## 实现与失败处理

构建时从同一提交生成版本清单，启动时对照本地运行库坐标与清单摘要。Java 取自当前进程。无需 SparkSession，输出不依赖 Git 仓库或网络。

## 验证

- AC-FR-CLI-004-01 以两条运行线同一提交生成的包为输入，核对以下结果。输出产品版本、提交、Spark 和 Scala 版本以及当前 Java 版本，与清单一致。
- AC-FR-CLI-004-02 在隔离副本中移除清单或交换两条线的清单，确认返回非零并指出缺失或冲突，不猜测构建身份。恢复原副本后复跑正常路径。
