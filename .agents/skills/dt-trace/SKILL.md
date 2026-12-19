---
name: dt-trace
description: 查询 DataTunnel 需求、设计、任务与验收的双向关联，评估变更影响和缺失引用。
---

在仓库根使用 `tools/requirements/dt-req`，命令说明见 `specs/README.md`。

从仓库根执行 tools/requirements/dt-req validate，再执行 trace ID 或 impact ID --format json。变更审查使用 impact --changed，并检查删除、移动、未登记路径和共享依赖。核对每条 AC 的目标环境、有效证据和版本，不能把图上邻近节点都解释为直接依赖。给出编号、原文件路径、关联方向、遗漏和候选回归，勿手改 generated。
