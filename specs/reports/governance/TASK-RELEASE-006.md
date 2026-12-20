# TASK-RELEASE-006 · 产品版本和标签

TR-RELEASE-004 / TDS-RELEASE-004 / AC-TR-RELEASE-004-01 / TC-RELEASE-006

实现提交 `a2ac5d4fc5e478fef1a3380c33c9562e512c3759`，本机验证快照 `a2ac5d4fc5e478fef1a3380c33c9562e512c3759`。执行 `tools/requirements/ci.sh quality`，37 项通过。另执行 `tools/requirements/dt-req commit-check --range 1030a6c4..a2ac5d4fc5e478fef1a3380c33c9562e512c3759`，5 个提交通过。

预期为按产品 SemVer 使用 SNAPSHOT 和带注释的 tag- 前缀，候选序号从 1 开始。拒绝版本不符、轻量标签、覆盖或复用已发布标签。

候选与 GA 标签测试通过，错误版本、轻量、重复及零编号被拒绝。

仅计 host 单元验证。远程操作、真实发行、第三方环境不在本证据内。未修改产品范围或 M5 阻塞记录。
