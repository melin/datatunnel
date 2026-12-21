# FTP / SFTP

[DataTunnel](../../README.md) › [手册](../README.md) › FTP / SFTP

## 简介

显式指定传输协议及端口。优先在受控网络使用 SFTP，核查主机信任、认证方式和远端根目录。

<!-- GENERATED:service:BEGIN -->
## 版本

Spark 3.5 / Scala 2.12 · READ (DISCOVERED) / WRITE (DISCOVERED)

Spark 4.1 / Scala 2.13 · —

## 方向

source / sink
<!-- GENERATED:service:END -->

## 安装

服务名 `ftp`，模块 [ftp](../../connectors/ftp/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。

## 依赖

外部运行库按模块 POM 和安装清单核对。

## 驱动

检查插件私有依赖。缺类时先核对模块版本，避免向 Spark 全局目录复制依赖。

<!-- GENERATED:options:BEGIN -->
## Source

校验列取自字段注解，初值取自声明。

### SOURCE · ftp

[FtpDataTunnelSourceOption](../../connectors/ftp/src/main/java/com/superior/datatunnel/plugin/ftp/FtpDataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `protocol` | `FtpProtocol` | 非空 | `FtpProtocol.FTP` | ftp 协议：ftp、sftp |
| `authType` | `AuthType` | 非空 | `AuthType.PASSWORD` | sftp 认证方式: password, sshkey |
| `username` | `String` | 非空 | `—` | 连接用户引用 |
| `password` | `String` | 按场景 | `—` | 口令引用，禁止明文 |
| `host` | `String` | 非空 | `—` | 可从执行节点访问的主机 |
| `port` | `Integer` | 非空 | `21` | 服务端口，按实例指定 |
| `format` | `FileFormat` | 非空 | `—` | 文件格式，例如 PARQUET。Kafka 使用 text 或 json |
| `sshKeyFile` | `String` | 按场景 | `—` | sftp keys file |
| `sshPassphrase` | `String` | 按场景 | `需替换` | SSH 私钥口令引用，必须外部提供 |
| `sep` | `String` | 按场景 | `","` | csv 字段分隔符 |
| `encoding` | `String` | 按场景 | `"UTF-8"` | csv 文件编码 |
| `header` | `boolean` | 按场景 | `true` | csv 文件，第一行是否为字段名 |
| `lineSep` | `String` | 按场景 | `—` | text 文件，行分隔符 |
| `timestampFormat` | `String` | 按场景 | `"yyyy-MM-dd HH:mm:ss[.SSS]"` | 时间戳解析或格式化模式 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `paths` | `String[]` | 非空 | `—` | 输入路径数组，至少一个有效路径 |

## Sink

校验列取自字段注解，初值取自声明。

### SINK · ftp

[FtpDataTunnelSinkOption](../../connectors/ftp/src/main/java/com/superior/datatunnel/plugin/ftp/FtpDataTunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `protocol` | `FtpProtocol` | 非空 | `FtpProtocol.FTP` | ftp 协议：ftp、sftp |
| `authType` | `AuthType` | 非空 | `AuthType.PASSWORD` | sftp 认证方式: password, sshkey |
| `username` | `String` | 非空 | `—` | 连接用户引用 |
| `password` | `String` | 按场景 | `—` | 口令引用，禁止明文 |
| `host` | `String` | 非空 | `—` | 可从执行节点访问的主机 |
| `port` | `Integer` | 非空 | `21` | 服务端口，按实例指定 |
| `format` | `FileFormat` | 非空 | `—` | 文件格式，例如 PARQUET。Kafka 使用 text 或 json |
| `sshKeyFile` | `String` | 按场景 | `—` | sftp keys file |
| `sshPassphrase` | `String` | 按场景 | `需替换` | SSH 私钥口令引用，必须外部提供 |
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

## 类型

用同一份样本检查文件编码、空字段、分隔符及日期解析，列式文件另核对物理类型。

## 示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [读取示例](../../examples/sql/ftp/source.sql)

<!-- GENERATED:examples/sql/ftp/source.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('ftp') OPTIONS (
    host = 'db.invalid',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    port = 22,
    protocol = 'SFTP',
    format = 'PARQUET',
    paths = ['/demo/orders/']
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/ftp/source.sql:END -->

### [写入示例](../../examples/sql/ftp/sink.sql)

<!-- GENERATED:examples/sql/ftp/sink.sql:BEGIN -->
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

SINK('ftp') OPTIONS (
    host = 'db.invalid',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    port = 22,
    protocol = 'SFTP',
    format = 'PARQUET',
    path = '/demo/new-run/',
    compression = 'ZSTD',
    writeMode = 'APPEND'
)
```
<!-- GENERATED:examples/sql/ftp/sink.sql:END -->

## 性能

记录文件数、平均文件大小和列表耗时，先排查小文件再增加并发。

## 安全

只授予所需方向的最小权限。使用凭据引用，日志和样本结果须脱敏。

## FAQ

控制并发连接。CSV 先验证编码与换行，上传中断时核实临时文件和最终长度，禁止盲目续传。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 验证

对照[连接器矩阵](README.md)和本机 `bin/datatunnel plugins list` 的方向及状态。上方版本信息来自构件发现快照，未实测的版本与环境组合均未认证。先用隔离样本核对行数、空值和关键字段，再扩大范围。

---

[连接器](README.md) · [故障排查](../user-guide/troubleshooting.md)
