# TASK-DEV-010 · 补丁回移与紧急修复

TR-DEV-009 / TDS-DEV-005 / AC-TR-DEV-009-01 / TC-DEV-009

实现提交 `a2ac5d4fc5e478fef1a3380c33c9562e512c3759`，本机验证快照 `a2ac5d4fc5e478fef1a3380c33c9562e512c3759`。执行 `tools/requirements/ci.sh quality`，37 项通过。另执行 `tools/requirements/dt-req commit-check --range 1030a6c4..a2ac5d4fc5e478fef1a3380c33c9562e512c3759`，5 个提交通过。

预期为回移使用 cherry-pick -x 并保留 FRS 和原提交，紧急补丁从受影响版本单独建 PR 并向主干同步。拒绝无来源的回移或整条主干合入维护分支。

模拟来源检查通过，遗漏需求、无来源、合并提交回移被拒绝。Hotfix 路径按规范复核。

仅计 host 单元验证。远程操作、真实发行、第三方环境不在本证据内。未修改产品范围或 M5 阻塞记录。
