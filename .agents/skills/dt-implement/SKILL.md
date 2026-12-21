---
name: dt-implement
description: 根据 DataTunnel TASK 编号实施正式研发任务，执行对应回归并记录实际结果。
---

在仓库根使用 `tools/requirements/dt-req`，命令说明见 `specs/README.md`。

读取 show、trace 和 ready TASK 编号，检查引用的设计、AC、前置任务和现有测试。未满足正式任务 DoR 时指出缺口并完成可行的调研或准备，不伪造批准。实现时保留旧 SQL 语义与双线边界。先跑最贴近的回归，再按 AC 指定环境扩展。状态进展与已执行事实一致，提交前不编造 commit。交付修改、验证、未覆盖环境与残留风险。

正式研发按 specs/governance/commits.md 使用 task start、review、rework、block、unblock。阻断只暂停关联工作，继续授权范围内就绪的独立任务。每个本地提交标题含主需求，正文列 Refs，实现还需 Design、Task、AC。禁止跳过钩子。实现提交后另行提交真实报告与完成记录。

## 用户文档同步

用户可见的命令、SQL、连接器、参数、依赖、构建和部署变更须同步产品 README、examples 和独立仓库 melin/datatunnel-website 的开发版手册。产品 docs 仅保留 planning。按 dev/docs/README.md 在独立网站工作区执行生成同步，核对差异并更新 dev/docs/manual.lock，禁止直接覆盖历史版或发布。每个 SPI 服务保留独立页面，核对读写方向、默认值、示例、风险和运行线差异。修改权威源码或示例后运行 `python3.11 -B dev/docs/generate.py`、`python3.11 -B dev/docs/check.py` 和 `python3.11 -B -m unittest discover dev/docs`，评审生成差异与手写说明。执行语义变更需按适用运行线回放示例。记录实际验证层级和未验证组合，不能仅更新时间或把语法通过当成集成通过。无用户影响时在评审中说明原因。
