# MongoDB

[DataTunnel](../../README.md) › [手册](../README.md) › MongoDB

限定 database 和 collection，按 sampleSize 核对稀疏字段。读取前检查分区器能否处理当前集合。

## 安装与能力

服务名 `mongodb`，模块 [mongodb](../../connectors/mongodb/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。模块声明的依赖包括 `org.mongodb.spark:mongo-spark-connector_${scala.bin.version}:${mongo-connector.version}`。

## 最小示例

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

## 数据核对与常见问题

默认 replace 和 upsertDocument=true，缺失字段可能被替换。检查 _id、Decimal128 与 null，先小批核对。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 方向与参数

以下为[包发现快照与字段约定](README.md)，校验列反映字段注解，初值取自声明。

<!-- GENERATED:options:BEGIN -->
**3.5**　READ (DISCOVERED) / WRITE (DISCOVERED)

**4.1**　—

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

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
