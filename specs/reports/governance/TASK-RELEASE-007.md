# TASK-RELEASE-007 · 版本支持与构件推广

TR-RELEASE-005 / TDS-RELEASE-005 / AC-TR-RELEASE-005-01 / TC-RELEASE-007

实现提交 `a2ac5d4fc5e478fef1a3380c33c9562e512c3759`，本机验证快照 `a2ac5d4fc5e478fef1a3380c33c9562e512c3759`。执行 `tools/requirements/ci.sh quality`，37 项通过。另执行 `tools/requirements/dt-req commit-check --range 1030a6c4..a2ac5d4fc5e478fef1a3380c33c9562e512c3759`，5 个提交通过。

预期为按大版本区分活跃、维护、安全和停止支持，GA 与候选绑定同一提交和双线构件摘要。拒绝 SNAPSHOT、缺失版本线、摘要或提交改变的推广。

支持周期与双线锁测试通过，缺线、错误摘要、提交变化及 SNAPSHOT 被拒绝。

仅计 host 单元验证。远程操作、真实发行、第三方环境不在本证据内。未修改产品范围或 M5 阻塞记录。
