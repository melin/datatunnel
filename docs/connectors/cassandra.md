# Cassandra

[DataTunnel](../../README.md) › [手册](../README.md) › Cassandra

## 简介

显式指定 keyspace 和实际端口，Bean 初值 9402，示例按 9042 配置。根据副本策略核对读写一致性。

<!-- GENERATED:service:BEGIN -->
## 版本

Spark 3.5 / Scala 2.12 · —

Spark 4.1 / Scala 2.13 · —

## 方向

source / sink
<!-- GENERATED:service:END -->

## 安装

服务名 `cassandra`，模块 [cassandra](../../connectors/cassandra/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。

## 依赖

模块声明的依赖包括 `com.datastax.spark:spark-cassandra-connector_${scala.bin.version}:${cassandra-connector.version}`、`org.apache.cassandra:java-driver-core-shaded:4.19.3`。

## 驱动

检查插件私有依赖。缺类时先核对模块版本，避免向 Spark 全局目录复制依赖。

<!-- GENERATED:options:BEGIN -->
## Source

校验列取自字段注解，初值取自声明。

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

## Sink

校验列取自字段注解，初值取自声明。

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

## 类型

用缺失键、空值和混合类型样本检查字段映射，注意键的编码。

## 示例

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

## 性能

按分片或键统计耗时，避免热点键压垮单个节点。

## 安全

只授予所需方向的最小权限。使用凭据引用，日志和样本结果须脱敏。

## FAQ

按分区键分组，控制 concurrentWrites。验证 TTL、时间戳及 null 对墓碑的影响。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 验证

对照[连接器矩阵](README.md)和本机 `bin/datatunnel plugins list` 的方向及状态。上方版本信息来自构件发现快照，未实测的版本与环境组合均未认证。先用隔离样本核对行数、空值和关键字段，再扩大范围。

---

[连接器](README.md) · [故障排查](../user-guide/troubleshooting.md)
