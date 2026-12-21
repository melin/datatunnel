# Apache Doris

[DataTunnel](../../README.md) › [手册](../README.md) › Apache Doris

## 简介

参数拼写为 feEnpoints。核对 FE 与 BE 均可达，真实环境验证阻塞。

<!-- GENERATED:service:BEGIN -->
## 版本

Spark 3.5 / Scala 2.12 · —

Spark 4.1 / Scala 2.13 · —

## 方向

source / sink
<!-- GENERATED:service:END -->

## 安装

服务名 `doris`，模块 [doris](../../connectors/doris/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。

## 依赖

模块声明的依赖包括 `org.apache.doris:spark-doris-connector-spark-3.5:26.0.0`。

## 驱动

检查插件私有依赖。缺类时先核对模块版本，避免向 Spark 全局目录复制依赖。

<!-- GENERATED:options:BEGIN -->
## Source

校验列取自字段注解，初值取自声明。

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

## Sink

校验列取自字段注解，初值取自声明。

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

## 类型

用空值、长字符串和时间戳核对字段类型与时区。

## 示例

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

## 性能

从单分区小样本开始，对照任务耗时和服务端限流逐步增加并发。

## 安全

只授予所需方向的最小权限。使用凭据引用，日志和样本结果须脱敏。

## FAQ

先核对键模型与 DECIMAL，检查导入状态和过滤行数，按批次标签排除已提交记录。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 验证

对照[连接器矩阵](README.md)和本机 `bin/datatunnel plugins list` 的方向及状态。上方版本信息来自构件发现快照，未实测的版本与环境组合均未认证。先用隔离样本核对行数、空值和关键字段，再扩大范围。

---

[连接器](README.md) · [故障排查](../user-guide/troubleshooting.md)
