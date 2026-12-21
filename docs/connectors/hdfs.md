# HDFS

[DataTunnel](../../README.md) › [手册](../README.md) › HDFS

## 简介

检查执行端的默认文件系统和目录权限。读用 paths 数组，写用 path。先写全新目录，控制 fileCount。

<!-- GENERATED:service:BEGIN -->
## 版本

Spark 3.5 / Scala 2.12 · READ (DISCOVERED) / WRITE (DISCOVERED)

Spark 4.1 / Scala 2.13 · READ (DISCOVERED) / WRITE (DISCOVERED)

## 方向

source / sink
<!-- GENERATED:service:END -->

## 安装

服务名 `hdfs`，模块 [hdfs](../../connectors/hdfs/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。

## 依赖

外部运行库按模块 POM 和安装清单核对。

## 驱动

检查插件私有依赖。缺类时先核对模块版本，避免向 Spark 全局目录复制依赖。

<!-- GENERATED:options:BEGIN -->
## Source

校验列取自字段注解，初值取自声明。

### SOURCE · hdfs

[HdfsDataTunnelSourceOption](../../connectors/hdfs/src/main/java/com/superior/datatunnel/plugin/hdfs/HdfsDataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `format` | `FileFormat` | 非空 | `—` | 文件格式，例如 PARQUET。Kafka 使用 text 或 json |
| `sep` | `String` | 按场景 | `","` | csv 字段分隔符 |
| `encoding` | `String` | 按场景 | `"UTF-8"` | csv 文件编码 |
| `header` | `boolean` | 按场景 | `true` | csv 文件，第一行是否为字段名 |
| `lineSep` | `String` | 按场景 | `—` | text 文件，行分隔符 |
| `timestampFormat` | `String` | 按场景 | `"yyyy-MM-dd HH:mm:ss[.SSS]"` | 时间戳解析或格式化模式 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `paths` | `String[]` | 非空 | `—` | 输入路径数组，至少一个有效路径 |

## Sink

校验列取自字段注解，初值取自声明。

### SINK · hdfs

[HdfsDataTunnelSinkOption](../../connectors/hdfs/src/main/java/com/superior/datatunnel/plugin/hdfs/HdfsDataTunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `format` | `FileFormat` | 非空 | `—` | 文件格式，例如 PARQUET。Kafka 使用 text 或 json |
| `sep` | `String` | 按场景 | `","` | csv 字段分隔符 |
| `encoding` | `String` | 按场景 | `"UTF-8"` | csv 文件编码 |
| `header` | `boolean` | 按场景 | `true` | csv 文件，第一行是否为字段名 |
| `lineSep` | `String` | 按场景 | `—` | text 文件，行分隔符 |
| `timestampFormat` | `String` | 按场景 | `"yyyy-MM-dd HH:mm:ss[.SSS]"` | 时间戳解析或格式化模式 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `writeMode` | `WriteMode` | 非空 | `WriteMode.APPEND` | 数据写入模式 |
| `compression` | `Compression` | 非空 | `—` | 文件压缩，不同文件格式, 支持压缩算法有差异，请参考spark 官方文档 |
| `path` | `String` | 非空 | `—` | 隔离输出路径 |
| `fileCount` | `Integer` | 按场景 | `—` | 输出文件数量 |
<!-- GENERATED:options:END -->

## 类型

用同一份样本检查文件编码、空字段、分隔符及日期解析，列式文件另核对物理类型。

## 示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [读取示例](../../examples/sql/hdfs/source.sql)

<!-- GENERATED:examples/sql/hdfs/source.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('hdfs') OPTIONS (
    format = 'PARQUET',
    paths = ['hdfs:///demo/orders/']
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/hdfs/source.sql:END -->

### [写入示例](../../examples/sql/hdfs/sink.sql)

<!-- GENERATED:examples/sql/hdfs/sink.sql:BEGIN -->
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

SINK('hdfs') OPTIONS (
    format = 'PARQUET',
    path = 'hdfs:///demo/new-run/',
    compression = 'ZSTD',
    writeMode = 'APPEND'
)
```
<!-- GENERATED:examples/sql/hdfs/sink.sql:END -->

## 性能

记录文件数、平均文件大小和列表耗时，先排查小文件再增加并发。

## 安全

只授予所需方向的最小权限。使用凭据引用，日志和样本结果须脱敏。

## FAQ

Parquet 保留结构，CSV 先核对表头和空串。检查实际文件数与行数，覆盖前验证文件系统替换能力。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 验证

对照[连接器矩阵](README.md)和本机 `bin/datatunnel plugins list` 的方向及状态。上方版本信息来自构件发现快照，未实测的版本与环境组合均未认证。先用隔离样本核对行数、空值和关键字段，再扩大范围。

---

[连接器](README.md) · [故障排查](../user-guide/troubleshooting.md)
