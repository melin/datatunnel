# M3 远端回归 · NFR-COMPAT-002

[草稿 PR #9](https://github.com/melin/datatunnel/pull/9) 以 #8 的 `2fcf7ee4d26f3116c0076b3ff1073812b149668a` 为基线，待验提交 `ab04f1ceca05e5dae9bf0eb591662f07f30873c8`。17 个新增提交。预期双线构建、四个运行组合、汇总及治理全部通过。

GitHub 显示 9/9 成功，无需重跑或 CI 修复。[FRS](https://github.com/melin/datatunnel/actions/runs/50570066188) 耗时 20 秒。[Spark core](https://github.com/melin/datatunnel/actions/runs/50570066193) 运行 build.sh、verify.sh、matrix.py，两条构建各约 2 分钟，3.5 的 JDK 11/17 与 4.1 的 JDK 17/21 各约 1 分钟，matrix-check 11 秒。另有 GitGuardian 检查通过。

覆盖范围见[本地记录](README.md)。JDBC 使用 H2。无生产或外部数据库认证，未合并或发布。
