# DataTunnel 需求工作台

**先从 [5.0 规格覆盖](generated/coverage-5.0.0.md) 和 [研发工作包](generated/packages.md) 开始。** 本次基线依据产品规划提交 `8bcd303` 建立。产品决策已经确认，具体拆分的需求、详细设计和测试步骤仍需评审。规格库不会把已存在的实现、测试定义或工具自测当成 DataTunnel 产品验收。

| 想解决的问题 | 入口 |
|---|---|
| 为什么做，哪些不做 | [原规划](../docs/planning/README.md) · [95 个决策、风险与场景映射](generated/decisions.md) |
| 需求在哪里 | [功能、非功能与技术需求索引](generated/index.md) · [领域](registry/domains.yaml) · [Epic 与 Feature](registry/features.yaml) |
| 如何找到设计、任务、AC 和测试 | [自动追溯矩阵](generated/matrix.md) · [按工作包查任务](generated/packages.md) |
| 哪些已就绪或仍被阻断 | [版本概览](generated/roadmap.md) · [发布准备度](generated/report.md) · [全范围覆盖](generated/coverage.md) |
| 怎么评审 | [生命周期](governance/lifecycle.md) · [就绪条件](governance/definition-of-ready.md) · [完成条件](governance/definition-of-done.md) |
| 怎么变更和验收 | [变更控制](governance/change-control.md) · [证据格式](governance/evidence.md) · [术语](glossary.md) |
| 如何用 Codex | [项目约定](../AGENTS.md) · [八个工作流](../.agents/skills/) · [工具说明](../tools/requirements/README.md) |

## 当前基线

| 版本 | 范围 | 使用方式 |
|---|---|---|
| 5.0.0 | 56 条需求草案，24 份工作包设计，64 个任务，112 条必要 AC 和 112 份测试规格 | 从 M0 开始评审。任务未开发，测试规格均未产生验收证据 |
| 5.1.0 | 8 条核心需求、两份设计草案、19 条必要 AC | 重点审查状态提交、恢复、安全覆盖和质量，进入版本前再细分任务与用例 |
| 5.2～5.5 | 14 条功能级规划 | 代表能力方向，不提前批准实现细节 |

[5.0 候选清单](generated/baseline-5.0.0.json)记录当前文件修订和内容摘要，供差异评审。正式冻结由版本负责人在评审后进行。本次未创建发布标签或批准记录。首批插件的具体支持范围以实测和版本评审为准。

## 最小操作路径

在仓库根运行。工具优先使用本地隔离环境。新检出需要先按[安装说明](../tools/requirements/README.md)安装依赖。

```bash
tools/requirements/dt-req validate
tools/requirements/dt-req trace Q25
tools/requirements/dt-req show FR-COMMIT-002
tools/requirements/dt-req ready TASK-COMMIT-001
tools/requirements/dt-req verify Q25 --format json
tools/requirements/dt-req coverage --version 5.0.0
tools/requirements/dt-req release-check 5.0.0
```

未就绪和未验收返回 3，查询失败或无效数据返回 2，成功返回 0。`verify` 核对已有证据，不会连接数据库运行测试。查询命令的 `--format json` 可供 Codex 或脚本读取。

## 手动走一遍 Q25

1. [R01](../docs/planning/02-current-state.md#L22) 记录先清表的风险，[Q25](../docs/planning/16-decision-records.md#L52) 要求安全覆盖不可降级。
2. 5.0 [FR-COMMIT-002](requirements/functional/commit/FR-COMMIT-002.md) 的最低承诺是保护旧表或在写入前明确拒绝。查看[提交设计](designs/commit/TDS-COMMIT-001.md)、[M0.3 复现](tasks/5.0.0/M0/TASK-COMMIT-002.md)和 [M5.4 任务](tasks/5.0.0/M5/TASK-COMMIT-001.md)。
3. [中断用例](tests/commit/TC-COMMIT-001.md)与[降级用例](tests/commit/TC-COMMIT-002.md)分别对应两条 AC，每条要在四个 Spark/JDK 组合核对。出现 8 个 NOT_RUN 表示没有匹配的执行通过记录。
4. 5.1 [FR-COMMIT-001](requirements/functional/commit/FR-COMMIT-001.md)要求真正提供安全发布。按[详细设计](designs/commit/TDS-COMMIT-002.md)验证五种场景。只拒绝所有覆盖请求不能通过这一版的正常发布标准。

## 维护原则

Git 中每条需求、设计、任务、用例只有一份权威文件，业务系统可管理人员与排期。使用工具创建草稿，编辑 YAML 和 Markdown，执行校验再重新生成索引。变更后按 [CI 入口](../tools/requirements/ci.sh)复核。`generated/` 由工具输出，手工修改会被覆盖。

`Q1～Q95` 始终指产品规划编号。本次需求管理专题的同号问题以治理文档表达，不复用产品 ID。未作为独立需求的范围、历史提案和管理决策仍保留原文引用。
