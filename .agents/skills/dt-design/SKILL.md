---
name: dt-design
description: 为 DataTunnel 的 FR、NFR 或 TR 编写技术设计 TDS，分析版本接口、运行时边界和实现选项。
---

在仓库根使用 `tools/requirements/dt-req`，命令说明见 `specs/README.md`。

从 trace 获取要求、约束和已有设计。先读对应 docs/planning 章节与实际源文件，对比现状和目标。按能力边界选择复用或 new design --requirement。写明接口、前置不变量、状态转移、失败与回退、两条 Spark 线差异，标出各 AC 由谁保证和仍需试验的假设。新 TDS 先送审，不能为通过就绪检查自行批准。
