---
schemaVersion: '1.0'
id: TDS-DEV-001
type: design
title: 研发状态及 Git 提交约束
domain: DEV
revision: 1
targetVersion: 1.0.0-dev
status: APPROVED
requirements:
- TR-DEV-001
- TR-DEV-002
- TR-DEV-003
- TR-DEV-004
- TR-DEV-005
references:
- docs/planning/dev-decisions.md
---

# TDS-DEV-001 · 研发状态及 Git 提交约束

## 方案与批准依据

依据 [研发决策](../../../docs/planning/dev-decisions.md) 中确认的 Q38～55。工具在 host 执行，独立于两条 Spark 运行线。

1. TR-DEV-001 使用 ready 前置检查、任务状态机与原子写回。失败不改变任务，blocked 独立维护。完成时验证已有实现提交、报告与预期实测。
2. TR-DEV-002 标题包含主需求，Refs 列出全部需求。实现提交另含 Design、Task 和 AC。暂存区与历史提交分别按自己的树解析，用父版本及变更记录核对删除。仅检查新增历史。
3. TR-DEV-003 在 AGENTS 与技能中限定工作包、授权、评审与交付。保留人工批准边界。
4. TR-DEV-004 仓库级钩子及 CI 传播非零退出码。安装遇到既有自定义入口时保留原有配置。可恢复安装前的本地配置。
5. TR-DEV-005 逐阶段统计任务和阻塞情况，生成 RTM。实现提交之后单独提交报告与完成记录，禁止递归引用。
