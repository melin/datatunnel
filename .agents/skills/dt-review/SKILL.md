---
name: dt-review
description: 审查 DataTunnel 变更是否符合规格和兼容要求，输出带位置、受影响需求与测试缺口的评审意见。
---

在仓库根使用 `tools/requirements/dt-req`，命令说明见 `specs/README.md`。

结合 git diff、impact --changed 和明确任务的 trace，检查未映射的新增或删除文件。逐项对照需求语义、设计及 AC，关注覆盖保护、旧插件、Spark 版本和未知提交重试。按严重性给出可复现的代码位置、影响和最小回归，区分事实和假设。没有发现时说明范围及剩余风险。只做评审时保留原文件。

检查每个新增提交的 FRS 标题、Refs 和适用的 Design、Task、AC。使用 commit-check --range 对照文件树，人工复核改动是否归属所列需求和报告是否可重现。超过 20 个文件或 800 行手写变更时评估拆分，生成物分开统计。

## 用户文档同步

用户可见的命令、SQL、连接器、参数、依赖、构建和部署变更须同步产品 README、examples 和独立仓库 melin/datatunnel-website 的开发版手册。产品 docs 仅保留 planning。按 dev/docs/README.md 在独立网站工作区执行生成同步，核对差异并更新 dev/docs/manual.lock，禁止直接覆盖历史版或发布。每个 SPI 服务保留独立页面，核对读写方向、默认值、示例、风险和运行线差异。修改权威源码或示例后运行 `python3.11 -B dev/docs/generate.py`、`python3.11 -B dev/docs/check.py` 和 `python3.11 -B -m unittest discover dev/docs`，评审生成差异与手写说明。执行语义变更需按适用运行线回放示例。记录实际验证层级和未验证组合，不能仅更新时间或把语法通过当成集成通过。无用户影响时在评审中说明原因。
