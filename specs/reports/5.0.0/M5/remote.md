# M5 远程回归 · FR-JDBC-003

[草稿 PR #11](https://github.com/melin/datatunnel/pull/11) 以 M4 的 `7f3168db93287deec4db3aa47d6ab4202f14da49` 为基线，验证 M5 的 `2c26b40812cb7451faacc788c0a612d253a277ee`，共 31 个提交。

预期和实测均为 9/9 成功。[FRS](https://github.com/melin/datatunnel/actions/runs/50582646543) 27 秒，GitGuardian 1 秒。[Spark core](https://github.com/melin/datatunnel/actions/runs/50582646513) 两条线构建成功，Spark 3.5 × JDK 11/17 和 4.1 × JDK 17/21 四组运行通过，matrix-check 9 秒。无需修改或重跑。未合并、未发布。

[本地报告](README.md) 中 OSS 与 Doris、StarRocks 的两项延期仍阻断验收，托管回归不代替真实外部服务认证。
