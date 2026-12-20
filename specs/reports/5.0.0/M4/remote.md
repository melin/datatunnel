# M4 远程回归 · FR-CONN-001

[草稿 PR #10](https://github.com/melin/datatunnel/pull/10) 从 #9 的 `ab04f1ceca05e5dae9bf0eb591662f07f30873c8` 到 `7f3168db93287deec4db3aa47d6ab4202f14da49` 共 15 个提交。

预期所有检查通过。GitHub 实测 9/9 成功，无需修复或重跑。[FRS](https://github.com/melin/datatunnel/actions/runs/50575715229) 12 秒，GitGuardian 1 秒。[Spark core](https://github.com/melin/datatunnel/actions/runs/50575715158) 运行 build.sh、verify.sh 和 matrix.py，3.5 与 4.1 构建各约 2 分钟。3.5 × JDK 11/17 各约 1 分钟，4.1 × JDK 17/21 各约 2 分钟。汇总耗时 8 秒。

驱动回归使用 H2 和单机双执行器，未认证生产数据库及跨主机分发。未合并、未发布。
