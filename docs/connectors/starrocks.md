# StarRocks

[DataTunnel](../../README.md) › [手册](../README.md) › StarRocks

## 简介

分别检查 JDBC 与 feEnpoints 端口、执行端到 BE 的网络。真实环境验证阻塞。

<!-- GENERATED:service:BEGIN -->
## 版本

Spark 3.5 / Scala 2.12 · —

Spark 4.1 / Scala 2.13 · —

## 方向

source / sink
<!-- GENERATED:service:END -->

## 安装

服务名 `starrocks`，模块 [starrocks](../../connectors/starrocks/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。

## 依赖

模块声明的依赖包括 `com.starrocks:starrocks-spark-connector-3.5_${scala.bin.version}:1.1.4`。

## 驱动

检查插件私有依赖。缺类时先核对模块版本，避免向 Spark 全局目录复制依赖。

<!-- GENERATED:options:BEGIN -->
## Source

校验列取自字段注解，初值取自声明。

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

## Sink

校验列取自字段注解，初值取自声明。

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

## 类型

用空值、长字符串和时间戳核对字段类型与时区。

## 示例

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

## 性能

从单分区小样本开始，对照任务耗时和服务端限流逐步增加并发。

## 安全

只授予所需方向的最小权限。使用凭据引用，日志和样本结果须脱敏。

## FAQ

核对主键表更新语义和导入回执，先固定小批次，超时后按标签查询状态。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 验证

对照[连接器矩阵](README.md)和本机 `bin/datatunnel plugins list` 的方向及状态。上方版本信息来自构件发现快照，未实测的版本与环境组合均未认证。先用隔离样本核对行数、空值和关键字段，再扩大范围。

---

[连接器](README.md) · [故障排查](../user-guide/troubleshooting.md)
