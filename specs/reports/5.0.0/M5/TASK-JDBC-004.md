# TASK-JDBC-004 · FR-JDBC-003

实现提交 `6635d3d101c2f64fab9fedb67ab4084cabf34c3d`，设计 TDS-JDBC-002。

## 预期

分别按明确约定的批量与更新语义写入，核对核对值和键，LOAD DATA 行为符合声明。要求纯 APPEND 但实现只支持 REPLACE，核对禁止自动替换原行。

## 实测

MySQL 主键冲突追加失败且保留旧行，更新与显式 REPLACE 各自核对 6 行。PostgreSQL COPY 6 行回读一致，第二次溢出返回分区 0 和 22003，表仍为 6 行。两张 MySQL 分表各 2 行，来源列可追踪，空匹配拒绝覆盖。

见 dev/spark/batch.md，按 batch.sh 的 Java 参数执行 BulkChecks 与 ShardChecks。MySQL 8.0、PostgreSQL 16，Spark 3.5.8 JDK11/17、4.1.2 JDK17/21 全通过。分表使用 M4 包，批写使用本次 clean verify 包。未测跨分区原子性及外部集群。
