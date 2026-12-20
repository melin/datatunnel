# TASK-LAKE-001 · FR-LAKE-001

实现提交 `add75624e65f47a61df54ae9f5d7f8de8cf918d8`，设计 TDS-LAKE-001。

## 预期

写入隔离 Paimon 表再经 Spark 回写 JDBC，核对往返主键集合与金额精度一致。缺匹配 Paimon Runtime，核对写入前指出缺口。

## 实测

MySQL 8 和 PostgreSQL 16 各两行回写源库新表，键、金额、时间戳与分区值均相等，Iceberg 两分区。缺 Paimon 和错线 Iceberg 被拒绝，未创建仓库。

按 connectors/lake/README.md 使用 lake.sh，首次用 javac 叠加 LakeCatalog。Spark 3.5 JDK11/17、4.1 JDK17/21 各通过。3.5 的 Iceberg 1.11.0 在 JDK11 失败，固定 1.10.2 重测。仅本地 Catalog，未测集群或 CDC。
