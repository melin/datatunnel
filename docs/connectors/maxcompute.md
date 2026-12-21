# MaxCompute

[DataTunnel](../../README.md) › [手册](../README.md) › MaxCompute

## 简介

指定项目与区域 HTTPS 端点，单独核对授权。写端默认 OVERWRITE，应显式使用 APPEND 和独立分区。

<!-- GENERATED:service:BEGIN -->
## 版本

Spark 3.5 / Scala 2.12 · —

Spark 4.1 / Scala 2.13 · —

## 方向

source / sink
<!-- GENERATED:service:END -->

## 安装

服务名 `maxcompute`，模块 [maxcompute](../../connectors/maxcompute/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。

## 依赖

模块声明的依赖包括 `com.aliyun.odps:odps-sdk-core:0.45.3-public`、`com.aliyun.odps:odps-sdk-commons:0.45.3-public`、`javax.mail:mail:1.4.7`。

## 驱动

检查插件私有依赖。缺类时先核对模块版本，避免向 Spark 全局目录复制依赖。

<!-- GENERATED:options:BEGIN -->
## Source

校验列取自字段注解，初值取自声明。

### SOURCE · maxcompute

[MaxcomputeDataTunnelSourceOption](../../connectors/maxcompute/src/main/java/com/superior/datatunnel/plugin/maxcompute/MaxcomputeDataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `projectName` | `String` | 按场景 | `—` | 项目标识 |
| `schemaName` | `String` | 按场景 | `—` | 等同 projectName, projectName 和 schemaName 只需设置一个 |
| `tableName` | `String` | 非空 | `—` | 源表或目标表，例如 orders |
| `accessKeyId` | `String` | 非空 | `—` | 访问标识引用 |
| `secretAccessKey` | `String` | 非空 | `—` | 访问密钥引用 |
| `endpoint` | `String` | 非空 | `"http://service.cn.maxcompute.aliyun.com/api"` | 服务端点，包含正确协议与区域 |
| `partitionSpec` | `String` | 按场景 | `—` | 分区表达式 |
| `condition` | `String` | 按场景 | `—` | 过滤表达式，如 id > 0 |

## Sink

校验列取自字段注解，初值取自声明。

### SINK · maxcompute

[MaxcomputeDataTunnelSinkOption](../../connectors/maxcompute/src/main/java/com/superior/datatunnel/plugin/maxcompute/MaxcomputeDataTunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `projectName` | `String` | 按场景 | `—` | 项目标识 |
| `schemaName` | `String` | 按场景 | `—` | 等同 projectName, projectName 和 schemaName 只需设置一个 |
| `tableName` | `String` | 非空 | `—` | 源表或目标表，例如 orders |
| `accessKeyId` | `String` | 非空 | `—` | 访问标识引用 |
| `secretAccessKey` | `String` | 非空 | `—` | 访问密钥引用 |
| `endpoint` | `String` | 非空 | `"http://service.cn.maxcompute.aliyun.com/api"` | 服务端点，包含正确协议与区域 |
| `writeMode` | `WriteMode` | 按场景 | `WriteMode.OVERWRITE` | 写入模式, 仅支持：append、overwrite，不支持 upsert |
| `partitionSpec` | `String` | 按场景 | `—` | maxcompute 不支持动态分区，如果要写入分区表，需要指定分区值，例如：pt='20230605' |
<!-- GENERATED:options:END -->

## 类型

用空值、长字符串和时间戳核对字段类型与时区。

## 示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [读取示例](../../examples/sql/maxcompute/source.sql)

<!-- GENERATED:examples/sql/maxcompute/source.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('maxcompute') OPTIONS (
    projectName = 'demo',
    tableName = 'orders',
    endpoint = '${DT_ENDPOINT}',
    accessKeyId = '${DT_ACCESS_KEY}',
    secretAccessKey = '${DT_SECRET_KEY}'
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/maxcompute/source.sql:END -->

### [写入示例](../../examples/sql/maxcompute/sink.sql)

<!-- GENERATED:examples/sql/maxcompute/sink.sql:BEGIN -->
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

SINK('maxcompute') OPTIONS (
    projectName = 'demo',
    tableName = 'orders_stage',
    endpoint = '${DT_ENDPOINT}',
    accessKeyId = '${DT_ACCESS_KEY}',
    secretAccessKey = '${DT_SECRET_KEY}',
    writeMode = 'APPEND'
)
```
<!-- GENERATED:examples/sql/maxcompute/sink.sql:END -->

## 性能

从单分区小样本开始，对照任务耗时和服务端限流逐步增加并发。

## 安全

只授予所需方向的最小权限。使用凭据引用，日志和样本结果须脱敏。

## FAQ

先对比列序、空分区及时间类型。按分区统计行数，限制作业并发。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 验证

对照[连接器矩阵](README.md)和本机 `bin/datatunnel plugins list` 的方向及状态。上方版本信息来自构件发现快照，未实测的版本与环境组合均未认证。先用隔离样本核对行数、空值和关键字段，再扩大范围。

---

[连接器](README.md) · [故障排查](../user-guide/troubleshooting.md)
