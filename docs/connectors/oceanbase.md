# OceanBase

[DataTunnel](../../README.md) › [手册](../README.md) › OceanBase

## 简介

先确定租户方言。jdbc 与 oceanbase 都声明同名服务，示例走 JDBC，单独插件使用 schemaName。两实现不能同时装入。

<!-- GENERATED:service:BEGIN -->
## 版本

Spark 3.5 / Scala 2.12 · READ (DISCOVERED) / WRITE (DISCOVERED)

Spark 4.1 / Scala 2.13 · READ (DISCOVERED) / WRITE (DISCOVERED)

## 方向

source / sink
<!-- GENERATED:service:END -->

## 安装

服务名 `oceanbase`，模块 [jdbc](../../connectors/jdbc/pom.xml)、[oceanbase](../../connectors/oceanbase/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。

## 依赖

模块声明的依赖包括 `com.oceanbase:oceanbase-client:2.4.15`、`com.oceanbase:spark-connector-oceanbase-3.5_2.12:1.4`。 参见 [JDBC 分片、模式与写入限制](jdbc.md)。

## 驱动

先核对 JDBC 驱动版本和授权。若报告 MISSING_DRIVER，按[驱动安装说明](../deployment/connector-installation.md)补齐后重新检查，避免同时加载多个版本。

<!-- GENERATED:options:BEGIN -->
## Source

校验列取自字段注解，初值取自声明。

### SOURCE · jdbc

[JdbcDataTunnelSourceOption](../../connectors/jdbc/src/main/java/com/superior/datatunnel/plugin/jdbc/JdbcDataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `databaseName` | `String` | 按场景 | `—` | 数据库名 |
| `schemaName` | `String` | 按场景 | `—` | 数据库 schema 名，如果是mysql或者oracle，databaseName和schemaName 任意填写一个。支持多个schema名称，逗号分隔。支持正则表达式 |
| `tableName` | `String` | 按场景 | `—` | 支持多个tableName，逗号分隔。支持正则表达式 |
| `query` | `String` | 按场景 | `—` | 源查询，使用数据源方言 |
| `username` | `String` | 非空 | `—` | 连接用户引用 |
| `password` | `String` | 按场景 | `—` | 口令引用，禁止明文 |
| `host` | `String` | 按场景 | `—` | 可从执行节点访问的主机 |
| `port` | `Integer` | 按场景 | `—` | 服务端口，按实例指定 |
| `jdbcUrl` | `String` | 按场景 | `—` | jdbc 连接地址，如果填写jdbcUrl, 就不需要填写host & port |
| `fetchsize` | `int` | 按场景 | `1000` | 每轮拉取行数，按行宽调小 |
| `queryTimeout` | `int` | 按场景 | `0` | 查询超时秒数，0 交由驱动处理 |
| `condition` | `String` | 按场景 | `—` | 数据过滤条件 |
| `partitionColumn` | `String` | 按场景 | `—` | 切片字段 |
| `partitionRecordCount` | `Integer` | 按场景 | `100000` | 每切片记录数量，用于计算切片数量，如果指定numPartitions，该值不生效, 默认：100000 |
| `numPartitions` | `Integer` | 按场景 | `—` | 并行分片数，受连接预算约束 |
| `lowerBound` | `String` | 按场景 | `—` | 切分下界，不能替代过滤条件 |
| `upperBound` | `String` | 按场景 | `—` | 切分上界，不能替代过滤条件 |
| `pushDownPredicate` | `boolean` | 按场景 | `true` | 尝试下推过滤 |
| `pushDownAggregate` | `boolean` | 按场景 | `true` | 尝试下推聚合 |
| `pushDownLimit` | `boolean` | 按场景 | `true` | 尝试下推行数限制 |
| `customSchema` | `String` | 按场景 | `—` | The custom schema to use for reading data from JDBC connectors. For example, \"id DECIMAL(38, 0), name STRING\" |

### SOURCE · oceanbase

[OceanBaseDataTunnelSourceOption](../../connectors/oceanbase/src/main/java/com/superior/datatunnel/plugin/oceanbase/OceanBaseDataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `schemaName` | `String` | 非空 | `—` | 模式名，例如 public |
| `tableName` | `String` | 非空 | `—` | 源表或目标表，例如 orders |
| `username` | `String` | 非空 | `—` | 连接用户引用 |
| `password` | `String` | 非空 | `—` | 口令引用，禁止明文 |
| `jdbcUrl` | `String` | 按场景 | `—` | jdbc 连接地址，如果填写jdbcUrl, 就不需要填写host & port |

## Sink

校验列取自字段注解，初值取自声明。

### SINK · jdbc

[JdbcDataTunnelSinkOption](../../connectors/jdbc/src/main/java/com/superior/datatunnel/plugin/jdbc/JdbcDataTunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `databaseName` | `String` | 按场景 | `—` | 数据库名 |
| `schemaName` | `String` | 按场景 | `—` | 数据库 schema 名，如果是mysql或者oracle，databaseName和schemaName 任意填写一个 |
| `tableName` | `String` | 非空 | `—` | 数据库表名 |
| `username` | `String` | 非空 | `—` | 连接用户引用 |
| `password` | `String` | 按场景 | `—` | 口令引用，禁止明文 |
| `host` | `String` | 按场景 | `—` | 可从执行节点访问的主机 |
| `port` | `Integer` | 按场景 | `—` | 服务端口，按实例指定 |
| `jdbcUrl` | `String` | 按场景 | `—` | jdbc 连接地址，如果填写jdbcUrl, 就不需要填写host & port |
| `upsertKeyColumns` | `String[]` | 按场景 | `—` | upsert 写入数据，指定表主键 |
| `writeMode` | `WriteMode` | 非空 | `WriteMode.APPEND` | 数据写入模式 |
| `batchsize` | `int` | 按场景 | `1024` | 每批写入行数，按事务大小调整 |
| `queryTimeout` | `int` | 按场景 | `0` | 查询超时秒数，0 交由驱动处理 |
| `truncate` | `boolean` | 按场景 | `false` | 清空目标的高风险选项 |
| `preActions` | `String[]` | 按场景 | `—` | 写前语句，需单独审查副作用 |
| `postActions` | `String[]` | 按场景 | `—` | 写后语句，失败需核对已提交数据 |
| `isolationLevel` | `String` | 按场景 | `"READ_UNCOMMITTED"` | 连接事务隔离级别，需驱动支持 |

### SINK · oceanbase

[OceanBaseDataTunnelSinkOption](../../connectors/oceanbase/src/main/java/com/superior/datatunnel/plugin/oceanbase/OceanBaseDataTunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `schemaName` | `String` | 非空 | `—` | 模式名，例如 public |
| `tableName` | `String` | 非空 | `—` | 源表或目标表，例如 orders |
| `username` | `String` | 非空 | `—` | 连接用户引用 |
| `password` | `String` | 非空 | `—` | 口令引用，禁止明文 |
| `jdbcUrl` | `String` | 按场景 | `—` | jdbc 连接地址，如果填写jdbcUrl, 就不需要填写host & port |
<!-- GENERATED:options:END -->

## 类型

对照数据库元数据核实 DECIMAL 精度、时间戳时区和可空列，抽查最大及最小值。

## 示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [读取示例](../../examples/sql/oceanbase/source.sql)

<!-- GENERATED:examples/sql/oceanbase/source.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('oceanbase') OPTIONS (
    jdbcUrl = '${DT_JDBC_URL}',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    databaseName = 'demo',
    tableName = 'orders',
    columns = ['id', 'amount']
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/oceanbase/source.sql:END -->

### [写入示例](../../examples/sql/oceanbase/sink.sql)

<!-- GENERATED:examples/sql/oceanbase/sink.sql:BEGIN -->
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

SINK('oceanbase') OPTIONS (
    jdbcUrl = '${DT_JDBC_URL}',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    databaseName = 'demo',
    tableName = 'orders_stage',
    columns = ['id', 'amount'],
    writeMode = 'APPEND'
)
```
<!-- GENERATED:examples/sql/oceanbase/sink.sql:END -->

## 性能

先看执行计划与索引。逐步增加分片并发，给业务连接池保留余量。

## 安全

只授予所需方向的最小权限。使用凭据引用，日志和样本结果须脱敏。

## FAQ

核对租户字符集与无符号列。若 plugins list 报冲突，重建单实现的隔离包。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 验证

对照[连接器矩阵](README.md)和本机 `bin/datatunnel plugins list` 的方向及状态。上方版本信息来自构件发现快照，未实测的版本与环境组合均未认证。先用隔离样本核对行数、空值和关键字段，再扩大范围。

---

[连接器](README.md) · [故障排查](../user-guide/troubleshooting.md)
