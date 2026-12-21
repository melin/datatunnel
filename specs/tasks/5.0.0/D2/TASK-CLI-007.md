---
schemaVersion: '1.0'
id: TASK-CLI-007
type: task
title: Java CLI 与历史调度协议
domain: CLI
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- FR-CLI-006
designs:
- TDS-CLI-006
criteria:
- AC-FR-CLI-006-01
dependsOn:
- TASK-SPARK-006
workPackage: D2.2
milestone: D2
components:
- cli
- core
- sdk
- dev/cli
verification:
- integration
completion:
  commit: 6156c4ba3a4c95eef42fdb9b0fbe1148131d291c
  report: specs/reports/5.0.0/D2/TASK-CLI-007.md
  expected: 预期保留版本、诊断、插件、作业命令和失败分类，未确认提交不得重放。
  actual: Spark 3.5.8 的 JDK 11/17、4.1.2 的 JDK 17/21 均以本地 Spark 和独立 H2 库对照 SQL、JSON，核对表内容、输入摘要和作业报告。故障注入覆盖退出码 2/3/4/5，成功为 0。
---

# TASK-CLI-007 · Java CLI 与历史调度协议

## D2-A 交付

Bash 用 exec 进入 Java 11，Picocli 只解析显式参数。轻命令读取清单与注册信息。重命令分离 Spark 输出和机器报告，子进程通过受限输入通道接收绑定。复用 BatchCli，摘要按历史编码逐字节比对。缺失最终提交证据保留未知，禁止重试。

## 回归

- A08 调度差分。对照所有历史子命令、标准流、inputDigest、报告、退出码及表内容。预期除白名单易变标识外相同，覆盖 0/2/3/4/5，轻命令无会话，未知提交仅尝试一次。
