# Apache Paimon

[DataTunnel](../../README.md) › [手册](../README.md) › Apache Paimon

Kafka 目标与独立 LakeCatalog.PAIMON 分开部署。独立会话启动前加载 org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions。

## 安装与能力

服务名 `paimon`，模块 [kafka](../../connectors/kafka/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。模块声明的依赖包括 `org.apache.iceberg:iceberg-spark-runtime-3.5_${scala.bin.version}:${iceberg.version}`、`org.apache.kafka:kafka-clients:${kafka.version}`、`org.apache.spark:spark-streaming_${scala.bin.version}:${spark.version}`、`org.apache.spark:spark-sql-kafka-0-10_${scala.bin.version}:${spark.version}`。

## 最小示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [写入示例](../../examples/sql/paimon/sink.sql)

<!-- GENERATED:examples/sql/paimon/sink.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('kafka') OPTIONS (
    servers = 'broker.invalid:9092',
    subscribe = 'demo',
    format = 'text',
    checkpointLocation = 'hdfs:///demo/checkpoint/'
)

SINK('paimon') OPTIONS (
    databaseName = 'demo',
    tableName = 'orders'
)
```
<!-- GENERATED:examples/sql/paimon/sink.sql:END -->

## 数据核对与常见问题

检查主键、分桶与时间精度，记录快照及消费进度。小批写观察压缩积压。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 方向与参数

以下为[包发现快照与字段约定](README.md)，校验列反映字段注解，初值取自声明。

<!-- GENERATED:options:BEGIN -->
**3.5**　WRITE (DISCOVERED)

**4.1**　—

### SINK · kafka

[DatalakeDatatunnelSinkOption](../../connectors/kafka/src/main/java/com/superior/datatunnel/plugin/kafka/DatalakeDatatunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `databaseName` | `String` | 按场景 | `—` | 库名，例如 demo |
| `schemaName` | `String` | 按场景 | `—` | 等同 databaseName, databaseName 和 schemaName 只需设置一个 |
| `tableName` | `String` | 非空 | `—` | 源表或目标表，例如 orders |
| `outputMode` | `OutputMode` | 按场景 | `OutputMode.APPEND` | 写入模式, 仅支持：append 和 complete |
| `mergeColumns` | `String` | 按场景 | `—` | 定义 delta/iceberg merge key，用于 merge sql |
| `compactionEnabled` | `boolean` | 按场景 | `true` | iceberg 写入时，是否开启压缩 |
| `partitionColumnNames` | `String` | 按场景 | `—` | 分区字段名, 多个逗号分割 |
<!-- GENERATED:options:END -->

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
