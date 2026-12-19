---
name: dt-implement
description: 根据 DataTunnel TASK 编号实施正式研发任务，执行对应回归并记录实际结果。
---

在仓库根使用 `tools/requirements/dt-req`，命令说明见 `specs/README.md`。

读取 show、trace 和 ready TASK 编号，检查引用的设计、AC、前置任务和现有测试。未满足正式任务 DoR 时指出缺口并完成可行的调研或准备，不伪造批准。实现时保留旧 SQL 语义与双线边界。先跑最贴近的回归，再按 AC 指定环境扩展。状态进展与已执行事实一致，提交前不编造 commit。交付修改、验证、未覆盖环境与残留风险。
