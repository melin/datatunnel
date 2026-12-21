# ClickHouse

[DataTunnel](../../README.md) › [手册](../README.md) › ClickHouse

核对 HTTP 协议、端口和 Spark 运行库后再试。按分区过滤，按批量观察小 Part 增长。

## 安装与能力

服务名 `clickhouse`，模块 [clickhouse](../../connectors/clickhouse/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。模块声明的依赖包括 `com.clickhouse.spark:clickhouse-spark-runtime-3.5_${scala.bin.version}:0.10.0`。

## 最小示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [读取示例](../../examples/sql/clickhouse/source.sql)

<!-- GENERATED:examples/sql/clickhouse/source.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('clickhouse') OPTIONS (
    host = 'db.invalid',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    port = 8123,
    databaseName = 'demo',
    tableName = 'orders'
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/clickhouse/source.sql:END -->

### [写入示例](../../examples/sql/clickhouse/sink.sql)

<!-- GENERATED:examples/sql/clickhouse/sink.sql:BEGIN -->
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

SINK('clickhouse') OPTIONS (
    host = 'db.invalid',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    port = 8123,
    databaseName = 'demo',
    tableName = 'orders_stage'
)
```
<!-- GENERATED:examples/sql/clickhouse/sink.sql:END -->

## 数据核对与常见问题

将 UInt64 和高精度 Decimal 在源端转换后比对。重复写入可能产生重复行，检查引擎去重规则。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 方向与参数

以下为[包发现快照与字段约定](README.md)，校验列反映字段注解，初值取自声明。

<!-- GENERATED:options:BEGIN -->
**3.5**　—

**4.1**　—

### SOURCE · clickhouse

[ClickhouseDataTunnelSourceOption](../../connectors/clickhouse/src/main/java/com/superior/datatunnel/plugin/clickhouse/ClickhouseDataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `databaseName` | `String` | 非空 | `—` | 库名，例如 demo |
| `tableName` | `String` | 非空 | `—` | 源表或目标表，例如 orders |
| `username` | `String` | 非空 | `—` | 连接用户引用 |
| `password` | `String` | 按场景 | `""` | 口令引用，禁止明文 |
| `host` | `String` | 按场景 | `—` | 可从执行节点访问的主机 |
| `port` | `Integer` | 按场景 | `—` | 服务端口，按实例指定 |
| `jdbcUrl` | `String` | 按场景 | `—` | jdbc 连接地址，如果填写jdbcUrl, 就不需要填写host & port |
| `condition` | `String` | 按场景 | `—` | 过滤表达式，如 id > 0 |
| `protocol` | `String` | 按场景 | `"http"` | 传输协议，按服务选择 |

### SINK · clickhouse

[ClickhouseDataTunnelSinkOption](../../connectors/clickhouse/src/main/java/com/superior/datatunnel/plugin/clickhouse/ClickhouseDataTunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `databaseName` | `String` | 非空 | `—` | 库名，例如 demo |
| `tableName` | `String` | 非空 | `—` | 源表或目标表，例如 orders |
| `username` | `String` | 非空 | `—` | 连接用户引用 |
| `password` | `String` | 按场景 | `""` | 口令引用，禁止明文 |
| `host` | `String` | 按场景 | `—` | 可从执行节点访问的主机 |
| `port` | `Integer` | 按场景 | `—` | 服务端口，按实例指定 |
| `jdbcUrl` | `String` | 按场景 | `—` | jdbc 连接地址，如果填写jdbcUrl, 就不需要填写host & port |
| `batchsize` | `int` | 按场景 | `10000` | 每批写入行数，按事务大小调整 |
| `protocol` | `String` | 按场景 | `"http"` | 传输协议，按服务选择 |
<!-- GENERATED:options:END -->

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
