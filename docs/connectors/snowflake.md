# Snowflake

[DataTunnel](../../README.md) › [手册](../README.md) › Snowflake

## 简介

限定 warehouse、databaseName、schemaName。先检查角色能否使用仓库，再控制并发和计算费用。

<!-- GENERATED:service:BEGIN -->
## 版本

Spark 3.5 / Scala 2.12 · —

Spark 4.1 / Scala 2.13 · —

## 方向

source / sink
<!-- GENERATED:service:END -->

## 安装

服务名 `snowflake`，模块 [snowflake](../../connectors/snowflake/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。

## 依赖

模块声明的依赖包括 `net.snowflake:spark-snowflake_${scala.bin.version}:3.1.5`、`net.snowflake:snowflake-jdbc:4.3.2`。

## 驱动

检查插件私有依赖。缺类时先核对模块版本，避免向 Spark 全局目录复制依赖。

<!-- GENERATED:options:BEGIN -->
## Source

校验列取自字段注解，初值取自声明。

### SOURCE · snowflake

[SnowflakeDataTunnelSourceOption](../../connectors/snowflake/src/main/java/com/superior/datatunnel/plugin/redshift/SnowflakeDataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `warehouse` | `String` | 按场景 | `—` | 计算仓库名称 |
| `databaseName` | `String` | 非空 | `—` | 数据库名 |
| `schemaName` | `String` | 按场景 | `—` | 数据库 schema 名 |
| `tableName` | `String` | 按场景 | `—` | 数据库表名 |
| `query` | `String` | 按场景 | `—` | 源查询，使用数据源方言 |
| `username` | `String` | 按场景 | `—` | 连接用户引用 |
| `password` | `String` | 按场景 | `""` | 口令引用，禁止明文 |
| `host` | `String` | 非空 | `—` | 可从执行节点访问的主机 |

## Sink

校验列取自字段注解，初值取自声明。

### SINK · snowflake

[SnowflakeDataTunnelSinkOption](../../connectors/snowflake/src/main/java/com/superior/datatunnel/plugin/redshift/SnowflakeDataTunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `warehouse` | `String` | 按场景 | `—` | 计算仓库名称 |
| `databaseName` | `String` | 非空 | `—` | 数据库名 |
| `schemaName` | `String` | 非空 | `—` | 数据库 schema 名 |
| `tableName` | `String` | 非空 | `—` | 数据库表名 |
| `username` | `String` | 按场景 | `—` | 连接用户引用 |
| `password` | `String` | 按场景 | `""` | 口令引用，禁止明文 |
| `host` | `String` | 非空 | `—` | 可从执行节点访问的主机 |
| `writeMode` | `WriteMode` | 非空 | `WriteMode.APPEND` | 数据写入模式 |
<!-- GENERATED:options:END -->

## 类型

用空值、长字符串和时间戳核对字段类型与时区。

## 示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [读取示例](../../examples/sql/snowflake/source.sql)

<!-- GENERATED:examples/sql/snowflake/source.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('snowflake') OPTIONS (
    host = 'db.invalid',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    schemaName = 'PUBLIC',
    warehouse = 'DEMO',
    databaseName = 'demo',
    tableName = 'orders'
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/snowflake/source.sql:END -->

### [写入示例](../../examples/sql/snowflake/sink.sql)

<!-- GENERATED:examples/sql/snowflake/sink.sql:BEGIN -->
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

SINK('snowflake') OPTIONS (
    host = 'db.invalid',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    schemaName = 'PUBLIC',
    warehouse = 'DEMO',
    databaseName = 'demo',
    tableName = 'orders_stage'
)
```
<!-- GENERATED:examples/sql/snowflake/sink.sql:END -->

## 性能

从单分区小样本开始，对照任务耗时和服务端限流逐步增加并发。

## 安全

只授予所需方向的最小权限。使用凭据引用，日志和样本结果须脱敏。

## FAQ

区分带时区时间和本地时间，核对大小写标识符与 NUMBER 精度，按查询记录查找部分提交。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 验证

对照[连接器矩阵](README.md)和本机 `bin/datatunnel plugins list` 的方向及状态。上方版本信息来自构件发现快照，未实测的版本与环境组合均未认证。先用隔离样本核对行数、空值和关键字段，再扩大范围。

---

[连接器](README.md) · [故障排查](../user-guide/troubleshooting.md)
