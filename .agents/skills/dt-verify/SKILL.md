---
name: dt-verify
description: 按 DataTunnel 需求 ID 核对 AC、运行适用测试并评估证据有效性，区分已有记录检查和真实执行。
---

在仓库根使用 `tools/requirements/dt-req`，命令说明见 `specs/README.md`。

执行 trace 和 verify --format json 取得逐环境缺口；verify 只核对记录。读每个 TC 的输入、断言和原始报告要求。用户要求实际验收时，在可用隔离环境执行相应测试并记录真实环境、构件、版本和结果；缺少资源时准确区分阻断与失败。按 specs/governance/evidence.md 写入唯一证据并重验，不拿开发环境替代目标构件。输出逐 AC 结论和遗留条件。

评审通过后按 specs/governance/commits.md 在 specs/reports 下记录任务 ID、完整实现提交、范围、命令、预期、实测及未验证环境。通过 task complete 回填，生成报告并单独作追溯提交。缺少真实环境时记录 BLOCKED 或 NOT_RUN，不代填通过。
