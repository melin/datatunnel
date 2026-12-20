---
name: dt-plan
description: 将已确认的 DataTunnel 需求及设计拆解成工作包、可独立验证的 TASK 和测试计划，检查依赖与就绪缺口。
---

在仓库根使用 `tools/requirements/dt-req`，命令说明见 `specs/README.md`。

从 specs/registry/milestones.yaml 读取 M 阶段和工作包，用 trace 核对 AC 与前置能力。用 new task --requirement 加 --work-package 建立 S 或 M 行为切片；填写设计、必要标准、组件、前置任务、验证方法及明确非目标。不同切片只关联自己交付的 AC。核查跨阶段依赖，执行 validate、ready 和 next，区分等待评审与正在阻塞的实现。
