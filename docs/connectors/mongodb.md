# MongoDB

[DataTunnel](../../README.md) › [手册](../README.md) › MongoDB

## 简介

限定 database 和 collection，按 sampleSize 核对稀疏字段。读取前检查分区器能否处理当前集合。

<!-- GENERATED:service:BEGIN -->
## 版本

Spark 3.5 / Scala 2.12 · READ (DISCOVERED) / WRITE (DISCOVERED)

Spark 4.1 / Scala 2.13 · —

## 方向

source / sink
<!-- GENERATED:service:END -->

## 安装

服务名 `mongodb`，模块 [mongodb](../../connectors/mongodb/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。

## 依赖

模块声明的依赖包括 `org.mongodb.spark:mongo-spark-connector_${scala.bin.version}:${mongo-connector.version}`。

## 驱动

检查插件私有依赖。缺类时先核对模块版本，避免向 Spark 全局目录复制依赖。

<!-- GENERATED:options:BEGIN -->
## Source

校验列取自字段注解，初值取自声明。

### SOURCE · mongodb

[MongodbDataTunnelSourceOption](../../connectors/mongodb/src/main/java/com/superior/datatunnel/plugin/mongodb/MongodbDataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `connectionUri` | `String` | 非空 | `"mongodb://localhost:27017/"` | The connection string configuration key. Default: mongodb://localhost:27017/ |
| `database` | `String` | 非空 | `—` | The database name configuration. |
| `collection` | `String` | 非空 | `—` | The collection name configuration. |
| `comment` | `String` | 按场景 | `—` | The comment to append to the write operation. Comments appear in the output of the Database Profiler. |
| `mongoClientFactory` | `String` | 按场景 | `CLIENT_FACTORY_DEFAULT` | MongoClientFactory configuration key. Default: com.mongodb.spark.sql.connector.connection.DefaultMongoClientFactory |
| `partitioner` | `String` | 按场景 | `PARTITIONER_DEFAULT` | The partitioner full class name. Default: com.mongodb.spark.sql.connector.read.partitioner.SamplePartitioner |
| `sampleSize` | `Integer` | 按场景 | `1000` | The number of documents to sample from the collection when inferring the schema. Default: 1000 |
| `condition` | `String` | 按场景 | `—` | 过滤表达式，如 id > 0 |

## Sink

校验列取自字段注解，初值取自声明。

### SINK · mongodb

[MongodbDataTunnelSinkOption](../../connectors/mongodb/src/main/java/com/superior/datatunnel/plugin/mongodb/MongodbDataTunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `writeMode` | `WriteMode` | 非空 | `WriteMode.APPEND` | 数据写入模式 |
| `connectionUri` | `String` | 非空 | `"mongodb://localhost:27017/"` | The connection string configuration key. Default: mongodb://localhost:27017/ |
| `database` | `String` | 非空 | `—` | The database name configuration. |
| `collection` | `String` | 非空 | `—` | The collection name configuration. |
| `comment` | `String` | 按场景 | `—` | The comment to append to the write operation. Comments appear in the output of the Database Profiler. |
| `mongoClientFactory` | `String` | 按场景 | `CLIENT_FACTORY_DEFAULT` | MongoClientFactory configuration key. Default: com.mongodb.spark.sql.connector.connection.DefaultMongoClientFactory |
| `convertJson` | `String` | 按场景 | `"false"` | Specifies whether the connector parses the string and converts extended JSON into BSON. |
| `idFieldList` | `String` | 按场景 | `"_id"` | Field or list of fields by which to split the collection data. To specify more than one field, separate them using a comma as shown in the following example: fieldName1,fieldName2 |
| `ignoreNullValues` | `boolean` | 按场景 | `false` | When true, the connector ignores any null values when writing, including null values in arrays and nested documents. |
| `maxBatchSize` | `Integer` | 按场景 | `512` | Specifies the maximum number of operations to batch in bulk operations. |
| `operationType` | `String` | 非空 | `"replace"` | Specifies the type of write operation to perform. You can set this to one of the following values: insert, replace, update |
| `ordered` | `boolean` | 按场景 | `true` | Specifies whether to perform ordered bulk operations. |
| `upsertDocument` | `boolean` | 按场景 | `true` | When true, replace and update operations will insert the data if no match exists.\nFor time series collections, you must set upsertDocument to false.. |
<!-- GENERATED:options:END -->

## 类型

用缺失键、空值和混合类型样本检查字段映射，注意键的编码。

## 示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [读取示例](../../examples/sql/mongodb/source.sql)

<!-- GENERATED:examples/sql/mongodb/source.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('mongodb') OPTIONS (
    connectionUri = 'mongodb://db.invalid:27017/',
    database = 'demo',
    collection = 'orders'
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/mongodb/source.sql:END -->

### [写入示例](../../examples/sql/mongodb/sink.sql)

<!-- GENERATED:examples/sql/mongodb/sink.sql:BEGIN -->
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

SINK('mongodb') OPTIONS (
    connectionUri = 'mongodb://db.invalid:27017/',
    database = 'demo',
    collection = 'orders_stage'
)
```
<!-- GENERATED:examples/sql/mongodb/sink.sql:END -->

## 性能

按分片或键统计耗时，避免热点键压垮单个节点。

## 安全

只授予所需方向的最小权限。使用凭据引用，日志和样本结果须脱敏。

## FAQ

默认 replace 和 upsertDocument=true，缺失字段可能被替换。检查 _id、Decimal128 与 null，先小批核对。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 验证

对照[连接器矩阵](README.md)和本机 `bin/datatunnel plugins list` 的方向及状态。上方版本信息来自构件发现快照，未实测的版本与环境组合均未认证。先用隔离样本核对行数、空值和关键字段，再扩大范围。

---

[连接器](README.md) · [故障排查](../user-guide/troubleshooting.md)
