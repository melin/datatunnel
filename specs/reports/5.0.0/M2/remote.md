# M2 托管复验 · TR-TEST-003 / FR-JOB-002

[草稿 PR #8](https://github.com/melin/datatunnel/pull/8) 基于 #7 的 `302508ba1ff444a6b53603f6232bf52a540e219b`，待验提交 `2fcf7ee4d26f3116c0076b3ff1073812b149668a`，20 个新增提交。触发方式为 pull_request。

预期两条构建、四个运行组合、矩阵汇总和治理检查全部成功。GitHub 实测 9/9 通过，无需重跑或改动。 [FRS](https://github.com/melin/datatunnel/actions/runs/50567590325) 用时 19 秒。[Spark core](https://github.com/melin/datatunnel/actions/runs/50567590369) 执行 build.sh、verify.sh 和 matrix.py，3.5 和 4.1 构建分别用时约 4 分钟和 2 分钟，3.5 + JDK 11/17、4.1 + JDK 17/21 运行均通过，汇总耗时 9 秒。

托管运行使用 H2。独立 MySQL 到 PostgreSQL 结果见 [TASK-JOB-002](TASK-JOB-002.md)。未合并、未发布，不覆盖 M3 与 JDK 11 性能告警。
