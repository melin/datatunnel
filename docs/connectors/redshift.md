# Amazon Redshift

[DataTunnel](../../README.md) › [手册](../README.md) › Amazon Redshift

## 简介

检查数据库和 S3 中转目录两侧权限，单次任务使用唯一 tempdir，核实 IAM 角色和区域。

<!-- GENERATED:service:BEGIN -->
## 版本

Spark 3.5 / Scala 2.12 · READ (DISCOVERED) / WRITE (DISCOVERED)

Spark 4.1 / Scala 2.13 · —

## 方向

source / sink
<!-- GENERATED:service:END -->

## 安装

服务名 `redshift`，模块 [redshift](../../connectors/redshift/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。

## 依赖

模块声明的依赖包括 `org.apache.spark:spark-avro_${scala.bin.version}:${spark.version}`、`io.github.spark-redshift-community:spark-redshift_${scala.bin.version}:6.5.0-spark_3.5`、`org.apache.hadoop:hadoop-aws:${hadoop.version}`、`software.amazon.awssdk:sts:${awssdk.v2.version}`、`software.amazon.awssdk:url-connection-client:${awssdk.v2.version}`、`com.amazonaws:aws-java-sdk-s3:${awssdk.v1.version}`、`com.amazonaws:aws-java-sdk-dynamodb:${awssdk.v1.version}`、`com.amazon.redshift:redshift-jdbc42:2.2.7`。

## 驱动

检查插件私有依赖。缺类时先核对模块版本，避免向 Spark 全局目录复制依赖。

<!-- GENERATED:options:BEGIN -->
## Source

校验列取自字段注解，初值取自声明。

### SOURCE · redshift

[RedshiftDataTunnelSourceOption](../../connectors/redshift/src/main/java/com/superior/datatunnel/plugin/redshift/RedshiftDataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `databaseName` | `String` | 按场景 | `—` | 数据库名 |
| `schemaName` | `String` | 按场景 | `—` | 数据库 schema 名 |
| `tableName` | `String` | 按场景 | `—` | 数据库表名 |
| `query` | `String` | 按场景 | `—` | 源查询，使用数据源方言 |
| `username` | `String` | 按场景 | `—` | 连接用户引用 |
| `password` | `String` | 按场景 | `""` | 口令引用，禁止明文 |
| `host` | `String` | 按场景 | `—` | 可从执行节点访问的主机 |
| `port` | `Integer` | 按场景 | `5439` | 服务端口，按实例指定 |
| `jdbcUrl` | `String` | 按场景 | `—` | jdbc 连接地址，如果填写jdbcUrl, 就不需要填写host & port |
| `region` | `String` | 非空 | `—` | AWS region |
| `tempdir` | `String` | 非空 | `—` | A writeable location in Amazon S3, to be used for unloaded data when reading and Avro data to be loaded into Redshift when writing. If you're using Redshift data source for Spark as part of a regular ETL pipeline, it can be useful to set a Lifecycle Policy on a bucket and use that as a temp location for this data. |
| `accessKeyId` | `String` | 非空 | `—` | AWS access key, must have write permissions to the S3 bucket |
| `secretAccessKey` | `String` | 非空 | `—` | AWS secret access key corresponding to provided access key |
| `iamRole` | `String` | 按场景 | `—` | Redshift 关联的 IAM 角色, 需要给该角色添加AK/CK用户ARN sts:AssumeRole 信任, 用于生成临时ak/ck |

## Sink

校验列取自字段注解，初值取自声明。

### SINK · redshift

[RedshiftDataTunnelSinkOption](../../connectors/redshift/src/main/java/com/superior/datatunnel/plugin/redshift/RedshiftDataTunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `databaseName` | `String` | 按场景 | `—` | 数据库名 |
| `schemaName` | `String` | 非空 | `—` | 数据库 schema 名 |
| `tableName` | `String` | 非空 | `—` | 数据库表名 |
| `username` | `String` | 按场景 | `—` | 连接用户引用 |
| `password` | `String` | 按场景 | `""` | 口令引用，禁止明文 |
| `host` | `String` | 按场景 | `—` | 可从执行节点访问的主机 |
| `port` | `Integer` | 按场景 | `5439` | 服务端口，按实例指定 |
| `jdbcUrl` | `String` | 按场景 | `—` | jdbc 连接地址，如果填写jdbcUrl, 就不需要填写host & port |
| `writeMode` | `WriteMode` | 非空 | `WriteMode.APPEND` | 数据写入模式 |
| `upsertKeyColumns` | `String[]` | 按场景 | `—` | upsert 写入数据，指定表主键 |
| `region` | `String` | 非空 | `—` | 服务区域标识 |
| `tempdir` | `String` | 非空 | `—` | A writeable location in Amazon S3, to be used for unloaded data when reading and Avro data to be loaded into Redshift when writing. If you're using Redshift data source for Spark as part of a regular ETL pipeline, it can be useful to set a Lifecycle Policy on a bucket and use that as a temp location for this data. |
| `accessKeyId` | `String` | 非空 | `—` | AWS access key, must have write permissions to the S3 bucket |
| `secretAccessKey` | `String` | 非空 | `—` | AWS secret access key corresponding to provided access key |
| `iamRole` | `String` | 非空 | `—` | Redshift 关联的 IAM 角色, 需要给该角色添加AK/CK用户ARN sts:AssumeRole 信任 |
| `preActions` | `String[]` | 按场景 | `—` | 写前语句，需单独审查副作用 |
| `postActions` | `String[]` | 按场景 | `—` | 写后语句，失败需核对已提交数据 |
| `includeColumnList` | `boolean` | 按场景 | `false` | 是否显式包含列名 |
<!-- GENERATED:options:END -->

## 类型

用空值、长字符串和时间戳核对字段类型与时区。

## 示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [读取示例](../../examples/sql/redshift/source.sql)

<!-- GENERATED:examples/sql/redshift/source.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('redshift') OPTIONS (
    host = 'db.invalid',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    schemaName = 'public',
    region = '${DT_REGION}',
    tempdir = 's3a://demo-bucket/temp/',
    accessKeyId = '${DT_ACCESS_KEY}',
    secretAccessKey = '${DT_SECRET_KEY}',
    iamRole = '${DT_ROLE}',
    databaseName = 'demo',
    tableName = 'orders'
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/redshift/source.sql:END -->

### [写入示例](../../examples/sql/redshift/sink.sql)

<!-- GENERATED:examples/sql/redshift/sink.sql:BEGIN -->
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

SINK('redshift') OPTIONS (
    host = 'db.invalid',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    schemaName = 'public',
    region = '${DT_REGION}',
    tempdir = 's3a://demo-bucket/temp/',
    accessKeyId = '${DT_ACCESS_KEY}',
    secretAccessKey = '${DT_SECRET_KEY}',
    iamRole = '${DT_ROLE}',
    databaseName = 'demo',
    tableName = 'orders_stage'
)
```
<!-- GENERATED:examples/sql/redshift/sink.sql:END -->

## 性能

从单分区小样本开始，对照任务耗时和服务端限流逐步增加并发。

## 安全

只授予所需方向的最小权限。使用凭据引用，日志和样本结果须脱敏。

## FAQ

核对 COPY 装载错误、列顺序和数值精度。提交确认后再按保留策略清理中转文件。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 验证

对照[连接器矩阵](README.md)和本机 `bin/datatunnel plugins list` 的方向及状态。上方版本信息来自构件发现快照，未实测的版本与环境组合均未认证。先用隔离样本核对行数、空值和关键字段，再扩大范围。

---

[连接器](README.md) · [故障排查](../user-guide/troubleshooting.md)
