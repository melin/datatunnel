# Kafka

[DataTunnel](../../README.md) › [手册](../README.md) › Kafka

## 简介

仅普通 text 或 json 消息。assign、subscribe、subscribePattern 选一项。为每个任务隔离 checkpoint，记录起止位点。

<!-- GENERATED:service:BEGIN -->
## 版本

Spark 3.5 / Scala 2.12 · READ (DISCOVERED) / WRITE (DISCOVERED)

Spark 4.1 / Scala 2.13 · —

## 方向

source / sink
<!-- GENERATED:service:END -->

## 安装

服务名 `kafka`，模块 [kafka](../../connectors/kafka/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。

## 依赖

模块声明的依赖包括 `org.apache.iceberg:iceberg-spark-runtime-3.5_${scala.bin.version}:${iceberg.version}`、`org.apache.kafka:kafka-clients:${kafka.version}`、`org.apache.spark:spark-streaming_${scala.bin.version}:${spark.version}`、`org.apache.spark:spark-sql-kafka-0-10_${scala.bin.version}:${spark.version}`。

## 驱动

检查插件私有依赖。缺类时先核对模块版本，避免向 Spark 全局目录复制依赖。

<!-- GENERATED:options:BEGIN -->
## Source

校验列取自字段注解，初值取自声明。

### SOURCE · kafka

[KafkaDataTunnelSourceOption](../../connectors/kafka/src/main/java/com/superior/datatunnel/plugin/kafka/KafkaDataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `format` | `String` | 非空 | `"text"` | 文件格式，例如 PARQUET。Kafka 使用 text 或 json |
| `deliveryGuarantee` | `String` | 按场景 | `"at-least-once"` | 普通消息重放语义，仅支持 at-least-once |
| `assign` | `String` | 按场景 | `—` | 显式分区分配，与订阅互斥 |
| `subscribe` | `String` | 按场景 | `—` | 主题列表，与分区分配及模式互斥 |
| `subscribePattern` | `String` | 按场景 | `—` | 正则订阅，与显式主题互斥 |
| `servers` | `String` | 非空 | `—` | 以逗号分隔的 broker 地址与端口 |
| `failOnDataLoss` | `boolean` | 按场景 | `false` | 位点不可用时是否报错 |
| `startingOffsets` | `String` | 按场景 | `—` | 可选值：earliest, latest |
| `startingTimestamp` | `Long` | 按场景 | `—` | 起读时间戳，毫秒 |
| `maxTriggerDelay` | `String` | 按场景 | `"15"` | 触发最大等待时间 |
| `minPartitions` | `Integer` | 按场景 | `—` | 最少分区提示 |
| `groupIdPrefix` | `String` | 按场景 | `—` | 消费组名称前缀 |
| `kafkaGroupId` | `String` | 按场景 | `—` | 显式消费组标识，避免共享 |
| `includeHeaders` | `boolean` | 按场景 | `false` | 读取消息头 |
| `startingOffsetsByTimestampStrategy` | `String` | 按场景 | `"error"` | 时间戳无对应位点的处理策略 |
| `checkpointLocation` | `String` | 按场景 | `—` | checkpoint 存储位置 |
| `triggerProcessingTime` | `Long` | 按场景 | `60L` | Trigger ProcessingTime, 单位秒，默认值：60 |

## Sink

校验列取自字段注解，初值取自声明。

### SINK · kafka

[KafkaDataTunnelSinkOption](../../connectors/kafka/src/main/java/com/superior/datatunnel/plugin/kafka/KafkaDataTunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `topic` | `String` | 非空 | `—` | 目标主题 |
| `servers` | `String` | 非空 | `—` | 以逗号分隔的 broker 地址与端口 |
<!-- GENERATED:options:END -->

## 类型

对照消息样本核实键和值的编码，分别检查空值和解析异常。

## 示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [读取示例](../../examples/sql/kafka/source.sql)

<!-- GENERATED:examples/sql/kafka/source.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('kafka') OPTIONS (
    servers = 'broker.invalid:9092',
    subscribe = 'demo',
    format = 'text',
    checkpointLocation = 'hdfs:///demo/checkpoint/'
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/kafka/source.sql:END -->

### [写入示例](../../examples/sql/kafka/sink.sql)

<!-- GENERATED:examples/sql/kafka/sink.sql:BEGIN -->
```sql
WITH orders AS (
    SELECT
        1 AS id,
        10.20 AS amount
)
DATATUNNEL
SOURCE('spark') OPTIONS (
    tableName = 'orders',
    columns = ['*']
)

SINK('kafka') OPTIONS (
    servers = 'broker.invalid:9092',
    topic = 'demo_out'
)
```
<!-- GENERATED:examples/sql/kafka/sink.sql:END -->

## 性能

按分区比较消息数与消费耗时，检查分区倾斜。

## 安全

只授予所需方向的最小权限。使用凭据引用，日志和样本结果须脱敏。

## FAQ

单列写入按字符串取值，多列序列化 JSON。仅 at-least-once，重放按业务键去重。源端不能直写 Hive，不支持 CDC。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 验证

对照[连接器矩阵](README.md)和本机 `bin/datatunnel plugins list` 的方向及状态。上方版本信息来自构件发现快照，未实测的版本与环境组合均未认证。先用隔离样本核对行数、空值和关键字段，再扩大范围。

---

[连接器](README.md) · [故障排查](../user-guide/troubleshooting.md)
