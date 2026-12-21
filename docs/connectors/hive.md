# Hive

[DataTunnel](../../README.md) › [手册](../README.md) › Hive

通过 Spark 会话目录访问，先 SHOW TABLES IN demo。写端默认 OVERWRITE，示例显式 APPEND 到预建表。

## 安装与能力

服务名 `hive`，模块 [hive](../../connectors/hive/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。外部运行库按模块 POM 和安装清单核对。

## 最小示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [读取示例](../../examples/sql/hive/source.sql)

<!-- GENERATED:examples/sql/hive/source.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('hive') OPTIONS (
    databaseName = 'demo',
    tableName = 'orders'
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/hive/source.sql:END -->

### [写入示例](../../examples/sql/hive/sink.sql)

<!-- GENERATED:examples/sql/hive/sink.sql:BEGIN -->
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

SINK('hive') OPTIONS (
    databaseName = 'demo',
    tableName = 'orders_stage',
    writeMode = 'APPEND'
)
```
<!-- GENERATED:examples/sql/hive/sink.sql:END -->

## 数据核对与常见问题

先核对分区列顺序和 DECIMAL。rebalance 控制文件规模，提交后按分区对账，表格式依赖需另配。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 方向与参数

以下为[包发现快照与字段约定](README.md)，校验列反映字段注解，初值取自声明。

<!-- GENERATED:options:BEGIN -->
**3.5**　READ (DISCOVERED) / WRITE (DISCOVERED)

**4.1**　READ (DISCOVERED) / WRITE (DISCOVERED)

### SOURCE · hive

[HiveDataTunnelSourceOption](../../connectors/hive/src/main/java/com/superior/datatunnel/plugin/hive/HiveDataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `databaseName` | `String` | 按场景 | `—` | 库名，例如 demo |
| `schemaName` | `String` | 按场景 | `—` | 等同 databaseName, databaseName 和 schemaName 只需设置一个 |
| `tableName` | `String` | 非空 | `—` | 源表或目标表，例如 orders |
| `condition` | `String` | 按场景 | `—` | 过滤表达式，如 id > 0 |
| `partitionSpec` | `String` | 按场景 | `—` | hive 表分区信息，例如：pt='20231201' and type='Login'，或者读取多个分区: pt>'20230718' and pt<='20230719' |

### SINK · hive

[HiveDataTunnelSinkOption](../../connectors/hive/src/main/java/com/superior/datatunnel/plugin/hive/HiveDataTunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `catalogName` | `String` | 按场景 | `—` | 已配置的 Spark Catalog |
| `databaseName` | `String` | 按场景 | `—` | 库名，例如 demo |
| `schemaName` | `String` | 按场景 | `—` | 等同 databaseName, databaseName 和 schemaName 只需设置一个 |
| `tableName` | `String` | 非空 | `—` | 源表或目标表，例如 orders |
| `partitionSpec` | `String` | 按场景 | `—` | hive 表分区信息，例如：pt='20231201', type='Login' |
| `writeMode` | `WriteMode` | 按场景 | `WriteMode.OVERWRITE` | 写入模式, 仅支持：append、overwrite，不支持 upsert |
| `fileFormat` | `FileFormat` | 非空 | `FileFormat.PARQUET` | hive 表文件格式，仅支持：orc、parquet、hudi、iceberg |
| `compression` | `Compression` | 非空 | `Compression.ZSTD` | 写入文件压缩算法, 仅支持：SNAPPY, ZLIB, LZO, ZSTD, LZ4 |
| `primaryKey` | `String` | 按场景 | `—` | hudi 表属性，自动建表时必须指定 |
| `preCombineField` | `String` | 按场景 | `—` | hudi 表属性，自动建表时必须指定 |
| `rebalance` | `Integer` | 按场景 | `—` | 主要控制输出文件数量。具体参考：https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-hints.html |
<!-- GENERATED:options:END -->

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
