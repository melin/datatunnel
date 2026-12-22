# TASK-TEST-009 提交故障与重放保护

测试实现 c626f19cb87211d972d2bbfd1f12c910af3eef39

TR-TEST-006 / TDS-TEST-004 / AC-TR-TEST-006-04 / TC-TEST-012。使用与 [TASK-TEST-008](TASK-TEST-008.md) 同一被测提交 08c58529ef94a3ef667cd1ba0cbcdd0cb812a620 及两条线类路径。依照[故障回放](../../../../dev/risks/components.md)执行 components.py fault 和 review_local.py。每个 Spark/JDK 组合新建独立 PostgreSQL 16 容器。通过 SparkRun.transfer 调用 PostgreSqlHelper.replace，测试代理只拦截本次 JDBC 提交。独立观察连接核对目标和依赖。

| 故障点 | 预期 | 实测 |
|---|---|---|
| partition-check | 第二分区首行违反约束，原表不变 | 23514，约束调用 3 次，未调用 commit，旧键 1 至 10000 逐个一致 |
| before-commit | 提交前断连，发布回滚 | 到达提交点后关闭连接，真实提交 0 次，旧键 1 至 10000 逐个一致 |
| lost-ack | 提交已发生，调用方收到异常，禁止重放 | 真实提交 1 次，收到成功回执 0 次，目标仅有新键 10001 至 10004 |

Spark 3.5.8 / JDK 11、17 和 Spark 4.1.2 / JDK 17、21 的 12 次故障均命中。表及依赖视图对象标识、定义和约束不变，运行尝试次数始终为 1。报告保留 UNKNOWN、核对目标和未知提交量，nextAttempt 全部拒绝。没有用超时替代故障断言。代理模拟 JDBC 回执丢失，未实施物理网络分区，也未认证其他数据库或追加模式。

tools/requirements/ci.sh quality 实测 50 项通过。逐项替换命中点、尝试次数、提交计数、回执、目标行数、DDL 和重放结论的主机反例均被拒绝。复核四组报告、独立核对代码和资源回收，未发现残留标签容器与网络。结果见[汇总](fault-review.json)和[脱敏原始记录](fault-raw.jsonl)。每行含 LF，摘要逐条一致。结果状态 REVIEW_REQUIRED，正式验收证据与发行绑定未变更。变更仅涉及测试和研发追溯，不修改用户可见行为、网站或保护规则。
