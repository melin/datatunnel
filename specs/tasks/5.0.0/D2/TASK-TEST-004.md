---
schemaVersion: '1.0'
id: TASK-TEST-004
type: task
title: 无 Python 发行验证
domain: TEST
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- TR-TEST-004
designs:
- TDS-TEST-002
criteria:
- AC-TR-TEST-004-01
dependsOn:
- TASK-BUILD-006
- TASK-DOC-009
workPackage: D2.8
milestone: D2
components:
- .github/workflows
- dev/release
- assembly
verification:
- end-to-end
completion:
  commit: 9cfdea82126c640b5020d310a72acf0f4ab08c65
  report: specs/reports/5.0.0/D2/TASK-TEST-004.md
  expected: 两条 Spark 线各由 JDK 17 构建一次，每条线的两个 JDK 回放同一归档。无 Python 进程，缺件与缺失验证结果阻止合并。
  actual: 本地四个断网容器均通过 README 首跑、CLI、SQL、外置 H2 数据核对和缺件拒绝。远端验证见下。
---

# TASK-TEST-004 · 无 Python 发行验证

## D2-A 交付

distribution.yml 分离构建与运行。极简环境排除解释器和别名，在构建与运行进程树审计调用。每线 JDK 17 主构建产物按 SHA 分发至两个独立运行环境，额外构建场景独立计数。只挂载包、外置 Spark、测试驱动和数据。失败上传脱敏证据并阻断。

## 回归

- A06 无 Python 解压。双线构建、校验、解压并回放轻命令、插件列表、SQL 和 H2，注入一次缺包。预期四组合均来自对应同一产物，全程无 Python 调用，缺包或任一失败阻止合并。
