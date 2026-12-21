# Apache Doris

[DataTunnel](../../README.md) › [手册](../README.md) › Apache Doris

参数拼写为 feEnpoints。核对 FE 与 BE 均可达，真实环境验证阻塞。

## 安装与能力

服务名 `doris`，模块 [doris](../../connectors/doris/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。模块声明的依赖包括 `org.apache.doris:spark-doris-connector-spark-3.5:26.0.0`。

## 最小示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [读取示例](../../examples/sql/doris/source.sql)

<!-- GENERATED:examples/sql/doris/source.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('doris') OPTIONS (
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    feEnpoints = 'fe.invalid:8030',
    databaseName = 'demo',
    tableName = 'orders'
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/doris/source.sql:END -->

### [写入示例](../../examples/sql/doris/sink.sql)

<!-- GENERATED:examples/sql/doris/sink.sql:BEGIN -->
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

SINK('doris') OPTIONS (
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    feEnpoints = 'fe.invalid:8030',
    databaseName = 'demo',
    tableName = 'orders_stage'
)
```
<!-- GENERATED:examples/sql/doris/sink.sql:END -->

## 数据核对与常见问题

先核对键模型与 DECIMAL，检查导入状态和过滤行数，按批次标签排除已提交记录。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 方向与参数

以下为[包发现快照与字段约定](README.md)，校验列反映字段注解，初值取自声明。

<!-- GENERATED:options:BEGIN -->
**3.5**　—

**4.1**　—

### SOURCE · doris

[DorisDataTunnelSourceOption](../../connectors/doris/src/main/java/com/superior/datatunnel/plugin/doris/DorisDataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `databaseName` | `String` | 非空 | `—` | 数据库名 |
| `tableName` | `String` | 非空 | `—` | 表名 |
| `username` | `String` | 非空 | `—` | doris 集群账号的用户名 |
| `password` | `String` | 按场景 | `—` | doris 集群账号的密码 |
| `feEnpoints` | `String` | 非空 | `—` | FE 的 HTTP 地址，支持输入多个FE地址，使用逗号分隔 |
| `condition` | `String` | 按场景 | `—` | 数据过滤条件 |

### SINK · doris

[DorisDataTunnelSinkOption](../../connectors/doris/src/main/java/com/superior/datatunnel/plugin/doris/DorisDataTunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `databaseName` | `String` | 非空 | `—` | 数据库名 |
| `tableName` | `String` | 非空 | `—` | 表名 |
| `username` | `String` | 非空 | `—` | doris 集群账号的用户名 |
| `password` | `String` | 非空 | `—` | doris 集群账号的密码 |
| `feEnpoints` | `String` | 非空 | `—` | FE 的 HTTP 地址，支持输入多个FE地址，使用逗号分隔 |
| `passthrough` | `boolean` | 按场景 | `false` | Straming: 设置该选项可以将 Kafka 消息中的 value 列不经过处理直接写入. doris.sink.streaming.passthrough |
| `fileFormat` | `FileFormat` | 按场景 | `FileFormat.CSV` | Stream Load 的数据格式。共支持 3 种格式：csv，json，arrow |
<!-- GENERATED:options:END -->

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
