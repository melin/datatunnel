# Cassandra

[DataTunnel](../../README.md) › [手册](../README.md) › Cassandra

显式指定 keyspace 和实际端口，Bean 初值 9402，示例按 9042 配置。根据副本策略核对读写一致性。

## 安装与能力

服务名 `cassandra`，模块 [cassandra](../../connectors/cassandra/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。模块声明的依赖包括 `com.datastax.spark:spark-cassandra-connector_${scala.bin.version}:${cassandra-connector.version}`、`org.apache.cassandra:java-driver-core-shaded:4.19.3`。

## 最小示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [读取示例](../../examples/sql/cassandra/source.sql)

<!-- GENERATED:examples/sql/cassandra/source.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('cassandra') OPTIONS (
    host = 'db.invalid',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    port = 9042,
    keyspace = 'demo',
    tableName = 'orders'
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/cassandra/source.sql:END -->

### [写入示例](../../examples/sql/cassandra/sink.sql)

<!-- GENERATED:examples/sql/cassandra/sink.sql:BEGIN -->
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

SINK('cassandra') OPTIONS (
    host = 'db.invalid',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    port = 9042,
    keyspace = 'demo',
    tableName = 'orders_stage'
)
```
<!-- GENERATED:examples/sql/cassandra/sink.sql:END -->

## 数据核对与常见问题

按分区键分组，控制 concurrentWrites。验证 TTL、时间戳及 null 对墓碑的影响。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 方向与参数

以下为[包发现快照与字段约定](README.md)，校验列反映字段注解，初值取自声明。

<!-- GENERATED:options:BEGIN -->
**3.5**　—

**4.1**　—

### SOURCE · cassandra

[CassandraDataTunnelSourceOption](../../connectors/cassandra/src/main/java/com/superior/datatunnel/plugin/cassandra/CassandraDataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `keyspace` | `String` | 非空 | `—` | 键空间名 |
| `tableName` | `String` | 非空 | `—` | 源表或目标表，例如 orders |
| `username` | `String` | 非空 | `—` | 连接用户引用 |
| `password` | `String` | 按场景 | `""` | 口令引用，禁止明文 |
| `host` | `String` | 非空 | `—` | 可从执行节点访问的主机 |
| `port` | `Integer` | 非空 | `9402` | 服务端口，按实例指定 |
| `condition` | `String` | 按场景 | `—` | 过滤表达式，如 id > 0 |
| `concurrentReads` | `Integer` | 按场景 | `512` | 并发读取数 |
| `consistencyLevel` | `String` | 按场景 | `"LOCAL_ONE"` | 读取一致性级别 |
| `fetchSizeInRows` | `Integer` | 按场景 | `1000` | 每页读取行数 |
| `metrics` | `Boolean` | 按场景 | `true` | 是否收集指标 |
| `readsPerSec` | `Integer` | 按场景 | `—` | 每秒读取数限制 |
| `splitSizeInMB` | `Integer` | 按场景 | `512` | 分片大小，MB |
| `throughputMBPerSec` | `Integer` | 按场景 | `—` | 吞吐限制，MB/s |

### SINK · cassandra

[CassandraDataTunnelSinkOption](../../connectors/cassandra/src/main/java/com/superior/datatunnel/plugin/cassandra/CassandraDataTunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `keyspace` | `String` | 非空 | `—` | 键空间名 |
| `tableName` | `String` | 非空 | `—` | 源表或目标表，例如 orders |
| `username` | `String` | 非空 | `—` | 连接用户引用 |
| `password` | `String` | 按场景 | `""` | 口令引用，禁止明文 |
| `host` | `String` | 非空 | `—` | 可从执行节点访问的主机 |
| `port` | `Integer` | 非空 | `9402` | 服务端口，按实例指定 |
| `batchGroupingBufferSize` | `Integer` | 按场景 | `1000` | 写入分组缓冲大小 |
| `batchGroupingKey` | `String` | 按场景 | `"partition"` | 写入分组策略 |
| `batchSizeBytes` | `Integer` | 按场景 | `1024` | 每批字节上限 |
| `batchSizeRows` | `Integer` | 按场景 | `—` | 每批记录数 |
| `concurrentWrites` | `Integer` | 按场景 | `5` | 并发写入数 |
| `concurrentLevel` | `String` | 按场景 | `"LOCAL_QUORUM"` | 写入一致性级别，按字段原名传入 |
| `ifNotExists` | `Boolean` | 按场景 | `false` | 条件插入开关 |
| `ignoreNulls` | `Boolean` | 按场景 | `false` | 是否忽略空值 |
| `metrics` | `Boolean` | 按场景 | `true` | 是否收集指标 |
| `throughputMBPerSec` | `Integer` | 按场景 | `—` | 吞吐限制，MB/s |
| `timestamp` | `Integer` | 按场景 | `0` | 写入时间戳 |
| `ttl` | `Integer` | 按场景 | `0` | 过期时间，按服务核实单位 |
<!-- GENERATED:options:END -->

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
