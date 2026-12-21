# StarRocks

[DataTunnel](../../README.md) › [手册](../README.md) › StarRocks

分别检查 JDBC 与 feEnpoints 端口、执行端到 BE 的网络。真实环境验证阻塞。

## 安装与能力

服务名 `starrocks`，模块 [starrocks](../../connectors/starrocks/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。模块声明的依赖包括 `com.starrocks:starrocks-spark-connector-3.5_${scala.bin.version}:1.1.4`。

## 最小示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [读取示例](../../examples/sql/starrocks/source.sql)

<!-- GENERATED:examples/sql/starrocks/source.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('starrocks') OPTIONS (
    host = 'db.invalid',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    port = 9030,
    feEnpoints = 'fe.invalid:8030',
    databaseName = 'demo',
    tableName = 'orders'
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/starrocks/source.sql:END -->

### [写入示例](../../examples/sql/starrocks/sink.sql)

<!-- GENERATED:examples/sql/starrocks/sink.sql:BEGIN -->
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

SINK('starrocks') OPTIONS (
    host = 'db.invalid',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    port = 9030,
    feEnpoints = 'fe.invalid:8030',
    databaseName = 'demo',
    tableName = 'orders_stage'
)
```
<!-- GENERATED:examples/sql/starrocks/sink.sql:END -->

## 数据核对与常见问题

核对主键表更新语义和导入回执，先固定小批次，超时后按标签查询状态。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 方向与参数

以下为[包发现快照与字段约定](README.md)，校验列反映字段注解，初值取自声明。

<!-- GENERATED:options:BEGIN -->
**3.5**　—

**4.1**　—

### SOURCE · starrocks

[StarrocksDataTunnelSourceOption](../../connectors/starrocks/src/main/java/com/superior/datatunnel/plugin/starrocks/StarrocksDataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `databaseName` | `String` | 按场景 | `—` | 库名，例如 demo |
| `schemaName` | `String` | 按场景 | `—` | 等同 databaseName, databaseName 和 schemaName 只需设置一个 |
| `tableName` | `String` | 非空 | `—` | 表名 |
| `username` | `String` | 非空 | `—` | StarRocks 集群账号的用户名 |
| `password` | `String` | 非空 | `—` | StarRocks 集群账号的密码 |
| `host` | `String` | 按场景 | `—` | 可从执行节点访问的主机 |
| `port` | `Integer` | 按场景 | `—` | 服务端口，按实例指定 |
| `jdbcUrl` | `String` | 按场景 | `—` | jdbc 连接地址，如果填写jdbcUrl, 就不需要填写host & port |
| `feEnpoints` | `String` | 非空 | `—` | FE 的 HTTP 地址，支持输入多个FE地址，使用逗号分隔 |
| `condition` | `String` | 按场景 | `—` | 数据过滤条件 |

### SINK · starrocks

[StarrocksDataTunnelSinkOption](../../connectors/starrocks/src/main/java/com/superior/datatunnel/plugin/starrocks/StarrocksDataTunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `databaseName` | `String` | 按场景 | `—` | 库名，例如 demo |
| `schemaName` | `String` | 按场景 | `—` | 等同 databaseName, databaseName 和 schemaName 只需设置一个 |
| `tableName` | `String` | 非空 | `—` | 表名 |
| `username` | `String` | 非空 | `—` | StarRocks 集群账号的用户名 |
| `password` | `String` | 非空 | `—` | StarRocks 集群账号的密码 |
| `host` | `String` | 按场景 | `—` | 可从执行节点访问的主机 |
| `port` | `Integer` | 按场景 | `—` | 服务端口，按实例指定 |
| `jdbcUrl` | `String` | 按场景 | `—` | jdbc 连接地址，如果填写jdbcUrl, 就不需要填写host & port |
| `feEnpoints` | `String` | 非空 | `—` | FE 的 HTTP 地址，支持输入多个FE地址，使用逗号分隔 |
<!-- GENERATED:options:END -->

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
