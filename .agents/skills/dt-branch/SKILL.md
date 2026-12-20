---
name: dt-branch
description: 管理 DataTunnel 短分支、PR、纯合并预演、回移、Hotfix、保护与清理。
---

先读 AGENTS.md、specs/governance/branches.md 和 commits.md。核对 git status、worktree、远端地址与实际头 SHA，默认仅操作 melin/datatunnel。禁止扩展到其他仓库或生产环境。

1. 已批准任务从最新 master 建 codex/ 或 fix/ 短分支，按 dt-implement、dt-review、dt-verify 交付。保持每个新提交含 FRS 标题与 Refs。可推送当前需求分支，创建草稿 PR，观察、修复和重跑 CI。
2. 合并、保护设置、标签或发布须有本次专项授权。核对 PR 基线、头提交和门禁绑定，变更后重新验证。用隔离工作树预演 Merge Commit，不能跳过钩子或改写历史。历史汇总的一次性授权不可继承。
3. 回移从目标 branch-N.x 建 fix/，使用 cherry-pick -x，核对原需求与提交。严重缺陷可从受影响分支或发布标签起 hotfix/，独立回归后向主干同步。冲突时停止并复核。
4. 清理前重新查询远端和开放 PR，确认目标提交 CI 通过，运行 branch.py cleanup。仅处理本次指定或由 Codex 创建的已合入临时分支，逐条比对期待 SHA。未通过则保留分支并记录原因。禁止自动删除 master、branch-* 或任何 Tag。
