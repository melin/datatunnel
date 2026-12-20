# TASK-DEV-007 · 分支生命周期

TR-DEV-006 / TDS-DEV-002 / AC-TR-DEV-006-01 / TC-DEV-006

实现提交 `a2ac5d4fc5e478fef1a3380c33c9562e512c3759`，本机验证快照 `a2ac5d4fc5e478fef1a3380c33c9562e512c3759`。执行 `tools/requirements/ci.sh quality`，37 项通过。另执行 `tools/requirements/dt-req commit-check --range 1030a6c4..a2ac5d4fc5e478fef1a3380c33c9562e512c3759`，5 个提交通过。

预期为保留旧主干，仅允许删除已合入且无依赖的指定短分支。存在独有提交、脏工作树或主干验证未通过时拒绝清理。

模拟清理检查通过，目标校验失败、脏树、依赖、非临时分支和非祖先被拒绝。

仅计 host 单元验证。远程操作、真实发行、第三方环境不在本证据内。未修改产品范围或 M5 阻塞记录。
