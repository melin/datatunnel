---
schemaVersion: '1.0'
id: TDS-CLI-006
type: design
title: Java CLI 与历史调度协议
domain: CLI
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- FR-CLI-006
references:
- docs/planning/distribution-decisions.md
- docs/planning/distribution-plan.md
---

# TDS-CLI-006 · Java CLI 与历史调度协议

## 接口与执行流程

Bash 用 exec 进入 Java 11，Picocli 只解析显式参数。轻命令读取清单与注册信息。重命令分离 Spark 输出和机器报告，子进程通过受限输入通道接收绑定。复用 BatchCli，摘要按历史编码逐字节比对。缺失最终提交证据保留未知，禁止重试。

## 验证边界

- AC-FR-CLI-006-01 由 cli/core/sdk/dev/cli 保证。对照所有历史子命令、标准流、inputDigest、报告、退出码及表内容，核对除白名单易变标识外相同，覆盖 0/2/3/4/5，轻命令无会话，未知提交仅尝试一次。

3.5 使用 Scala 2.12 和 JDK 11/17，4.1 使用 Scala 2.13 和 JDK 17/21。构建使用 JDK 17。按各 AC 环境分别留证，未实测组合不推定通过。失败保留原包与脱敏诊断，按变更单 CR-RELEASE-001 回退。
