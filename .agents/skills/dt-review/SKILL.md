---
name: dt-review
description: 审查 DataTunnel 变更是否符合规格和兼容要求，输出带位置、受影响需求与测试缺口的评审意见。
---

在仓库根使用 `tools/requirements/dt-req`，命令说明见 `specs/README.md`。

结合 git diff、impact --changed 和明确任务的 trace，检查未映射的新增或删除文件。逐项对照需求语义、设计及 AC，关注覆盖保护、旧插件、Spark 版本和未知提交重试。按严重性给出可复现的代码位置、影响和最小回归，区分事实和假设。没有发现时说明范围及剩余风险。只做评审时保留原文件。
