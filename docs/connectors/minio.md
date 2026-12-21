# MinIO

[DataTunnel](../../README.md) › [手册](../README.md) › MinIO

使用 S3 实现和显式 endpoint，先核实 TLS 证书、桶名和寻址方式，不能套用公有云区域默认值。

## 安装与能力

服务名 `minio`，模块 [s3](../../connectors/s3/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。外部运行库按模块 POM 和安装清单核对。

## 最小示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [读取示例](../../examples/sql/minio/source.sql)

<!-- GENERATED:examples/sql/minio/source.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('minio') OPTIONS (
    endpoint = '${DT_ENDPOINT}',
    region = '${DT_REGION}',
    accessKey = '${DT_ACCESS_KEY}',
    secretKey = '${DT_SECRET_KEY}',
    sslEnabled = true,
    format = 'PARQUET',
    paths = ['s3a://demo-bucket/demo/orders/']
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/minio/source.sql:END -->

### [写入示例](../../examples/sql/minio/sink.sql)

<!-- GENERATED:examples/sql/minio/sink.sql:BEGIN -->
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

SINK('minio') OPTIONS (
    endpoint = '${DT_ENDPOINT}',
    region = '${DT_REGION}',
    accessKey = '${DT_ACCESS_KEY}',
    secretKey = '${DT_SECRET_KEY}',
    sslEnabled = true,
    format = 'PARQUET',
    path = 's3a://demo-bucket/demo/new-run/',
    compression = 'ZSTD',
    writeMode = 'APPEND'
)
```
<!-- GENERATED:examples/sql/minio/sink.sql:END -->

## 数据核对与常见问题

小对象多时调低 fileCount，按前缀列举对象并回读 Parquet，保留旧前缀以便恢复。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 方向与参数

以下为[包发现快照与字段约定](README.md)，校验列反映字段注解，初值取自声明。

<!-- GENERATED:options:BEGIN -->
**3.5**　READ (DISCOVERED) / WRITE (DISCOVERED)

**4.1**　READ (DISCOVERED) / WRITE (DISCOVERED)

### SOURCE · s3

[S3DataTunnelSourceOption](../../connectors/s3/src/main/java/com/superior/datatunnel/plugin/s3/S3DataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `endpoint` | `String` | 按场景 | `—` | 服务端点，包含正确协议与区域 |
| `region` | `String` | 按场景 | `—` | 服务区域标识 |
| `accessKey` | `String` | 按场景 | `—` | 访问标识引用 |
| `secretKey` | `String` | 按场景 | `—` | 访问密钥引用 |
| `fsClientImpl` | `String` | 按场景 | `—` | 文件系统客户端实现类全名 |
| `sslEnabled` | `boolean` | 按场景 | `false` | 是否启用 TLS |
| `connectionTimeout` | `int` | 按场景 | `600000` | 连接超时时间，核对客户端单位 |
| `format` | `FileFormat` | 非空 | `—` | 文件格式，例如 PARQUET。Kafka 使用 text 或 json |
| `sep` | `String` | 按场景 | `","` | csv 字段分隔符 |
| `encoding` | `String` | 按场景 | `"UTF-8"` | csv 文件编码 |
| `header` | `boolean` | 按场景 | `true` | csv 文件，第一行是否为字段名 |
| `lineSep` | `String` | 按场景 | `—` | text 文件，行分隔符 |
| `timestampFormat` | `String` | 按场景 | `"yyyy-MM-dd HH:mm:ss[.SSS]"` | 时间戳解析或格式化模式 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `paths` | `String[]` | 非空 | `—` | 输入路径数组，至少一个有效路径 |

### SINK · s3

[S3DataTunnelSinkOption](../../connectors/s3/src/main/java/com/superior/datatunnel/plugin/s3/S3DataTunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `endpoint` | `String` | 按场景 | `—` | 服务端点，包含正确协议与区域 |
| `region` | `String` | 按场景 | `—` | 服务区域标识 |
| `accessKey` | `String` | 按场景 | `—` | 访问标识引用 |
| `secretKey` | `String` | 按场景 | `—` | 访问密钥引用 |
| `fsClientImpl` | `String` | 按场景 | `—` | 文件系统客户端实现类全名 |
| `sslEnabled` | `boolean` | 按场景 | `false` | 是否启用 TLS |
| `connectionTimeout` | `int` | 按场景 | `600000` | 连接超时时间，核对客户端单位 |
| `format` | `FileFormat` | 非空 | `—` | 文件格式，例如 PARQUET。Kafka 使用 text 或 json |
| `sep` | `String` | 按场景 | `","` | csv 字段分隔符 |
| `encoding` | `String` | 按场景 | `"UTF-8"` | csv 文件编码 |
| `header` | `boolean` | 按场景 | `true` | csv 文件，第一行是否为字段名 |
| `lineSep` | `String` | 按场景 | `—` | text 文件，行分隔符 |
| `timestampFormat` | `String` | 按场景 | `"yyyy-MM-dd HH:mm:ss[.SSS]"` | 时间戳解析或格式化模式 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `compression` | `Compression` | 按场景 | `—` | 文件压缩，不同文件格式, 支持压缩算法有差异，请参考spark 官方文档 |
| `writeMode` | `WriteMode` | 非空 | `WriteMode.APPEND` | 数据写入模式 |
| `path` | `String` | 非空 | `—` | 隔离输出路径 |
| `fileCount` | `Integer` | 按场景 | `—` | 输出文件数量 |
<!-- GENERATED:options:END -->

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
