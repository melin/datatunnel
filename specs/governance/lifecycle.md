# 需求生命周期与状态归属

## 审批与交付分离

需求的 approvalStatus 由产品决策驱动。DRAFT 提案进入 REVIEWING，退回时回到草稿。批准进入 APPROVED，停用经历 DEPRECATED 和 RETIRED。取消使用 CANCELLED 并记录原因，已发布能力遵循迁移政策。blocked 与 blockReason 单独记录，不要覆盖当前阶段。

| 对象 | 工作状态 | 谁有权改变 |
|---|---|---|
| 需求 | 审批状态外加工具推导的交付状态 | 产品负责人批准、调整范围或取消。工具不自动批准 |
| 设计 | DRAFT → REVIEWING → APPROVED → SUPERSEDED | 设计评审，保留旧方案关联 |
| 任务 | TODO → READY → IN_PROGRESS → IN_REVIEW → DONE，或 CANCELLED | 研发维护事实，不能替代需求验收 |
| 用例 | DRAFT → ACTIVE → DEPRECATED | 测试维护者。执行结果另记 EV |
| 缺陷 | OPEN → CONFIRMED → FIXED → CLOSED，或 REJECTED | 复现后确认，回归后关闭 |
| 变更 | DRAFT → REVIEWING → APPROVED → IMPLEMENTED，或 CANCELLED | 产品和技术评审 |
| 发行 | PLANNED → DEVELOPING → RC → RELEASED | 获授权的发行负责人 |

## 交付计算

1. 先检查需求 [DoR](definition-of-ready.md)，输出 NOT_READY 或 READY。
2. 任一有效任务进入开发、评审或完成则显示 IN_PROGRESS。若流程越过就绪条件，仍列出缺口，质量检查会阻断。
3. 必要任务均有完成记录时显示 IMPLEMENTED。关联任务至少一项，取消项不计入分母。
4. 必要 AC 的每个方法与环境都有有效用例和通过证据，阻断项清零，才显示 VERIFIED。未运行、跳过、失败、过期都不能计入通过。
5. 满足验收且经授权在对应正式版本发布后显示 RELEASED。工具只读取发行状态，不发版。

变更后针对当前修订重新计算，不回写历史验收。`ready` 判断前提，`next` 仅列未启动且当前可执行的任务。任务前置通过 dependsOn 和 milestones 中的阶段依赖共同表达，M3 与 M4 可并行。

## 管理角色

Codex 可整理草稿、提出设计、维护真实进度、执行测试、写入实际证据和生成报告。不得自行改变用户已批准语义、删除必要环境或降低验收要求。临时排查、解释与局部缺陷修复可以直接进行，必要时补录可追溯记录。
