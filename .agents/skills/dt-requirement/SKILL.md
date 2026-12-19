---
name: dt-requirement
description: 根据 DataTunnel 产品决策、已有行为或新增请求起草和修订 FR、NFR、TR，评估需求范围及变更级别。
---

在仓库根使用 `tools/requirements/dt-req`，命令说明见 `specs/README.md`。

查 specs/registry/domains.yaml 和 tools/requirements/dt-req trace Q25（将 Q25 换成实际来源）。先确认该编号属于产品规划，治理讨论的同号问题不能混用。用 list --domain 查重，能独立验收才拆分。存量行为从源码和真实包分别核对。用 new 起草，写出正常、异常和兼容边界的可验证 AC。批准前标 DRAFT 或 REVIEWING。修改已批准语义前执行 impact 并按变更控制建立 CR，保留被替代的 ID。
