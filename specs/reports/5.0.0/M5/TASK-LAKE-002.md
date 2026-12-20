# TASK-LAKE-002 · FR-LAKE-002

实现提交 `add75624e65f47a61df54ae9f5d7f8de8cf918d8`，设计 TDS-LAKE-001。

## 预期

写入 Iceberg 并按限定名回读，核对核对值及分区，Kafka 插件不作为前提。加载错误版本的 Runtime，核对禁止混装并提示目标版本。

## 实测

MySQL 8 和 PostgreSQL 16 各两行回写源库新表，键、金额、时间戳与分区值均相等，Iceberg 两分区。缺 Paimon 和错线 Iceberg 被拒绝，未创建仓库。

按 connectors/lake/README.md 使用 lake.sh，首次用 javac 叠加 LakeCatalog。Spark 3.5 JDK11/17、4.1 JDK17/21 各通过。3.5 的 Iceberg 1.11.0 在 JDK11 失败，固定 1.10.2 重测。仅本地 Catalog，未测集群或 CDC。
