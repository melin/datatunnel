# OpenSearch

[DataTunnel](../../README.md) › [手册](../README.md) › OpenSearch

## 简介

明确 index 和节点列表。先在临时索引固定 mapping，限制分片并发。

<!-- GENERATED:service:BEGIN -->
## 版本

Spark 3.5 / Scala 2.12 · —

Spark 4.1 / Scala 2.13 · —

## 方向

source / sink
<!-- GENERATED:service:END -->

## 安装

服务名 `opensearch`，模块 [opensearch](../../connectors/opensearch/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。

## 依赖

模块声明的依赖包括 `org.opensearch.client:opensearch-spark-35_${scala.bin.version}:${spark-opensearch.version}`。

## 驱动

检查插件私有依赖。缺类时先核对模块版本，避免向 Spark 全局目录复制依赖。

<!-- GENERATED:options:BEGIN -->
## Source

校验列取自字段注解，初值取自声明。

### SOURCE · opensearch

[OpenSearchDataTunnelSourceOption](../../connectors/opensearch/src/main/java/com/superior/datatunnel/plugin/opensearch/OpenSearchDataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `nodes` | `String` | 非空 | `"localhost"` | 服务节点列表 |
| `port` | `Integer` | 非空 | `9200` | 服务端口，按实例指定 |
| `index` | `String` | 非空 | `—` | 目标索引名 |
| `query` | `String` | 按场景 | `—` | 源查询，使用数据源方言 |

## Sink

校验列取自字段注解，初值取自声明。

### SINK · opensearch

[OpenSearchDataTunnelSinkOption](../../connectors/opensearch/src/main/java/com/superior/datatunnel/plugin/opensearch/OpenSearchDataTunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `nodes` | `String` | 非空 | `"localhost"` | 服务节点列表 |
| `port` | `Integer` | 非空 | `9200` | 服务端口，按实例指定 |
| `index` | `String` | 非空 | `—` | 目标索引名 |
| `indexId` | `String` | 按场景 | `—` | 文档标识列 |
<!-- GENERATED:options:END -->

## 类型

用缺失键、空值和混合类型样本检查字段映射，注意键的编码。

## 示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [读取示例](../../examples/sql/opensearch/source.sql)

<!-- GENERATED:examples/sql/opensearch/source.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('opensearch') OPTIONS (
    nodes = 'os.invalid',
    index = 'orders'
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/opensearch/source.sql:END -->

### [写入示例](../../examples/sql/opensearch/sink.sql)

<!-- GENERATED:examples/sql/opensearch/sink.sql:BEGIN -->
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

SINK('opensearch') OPTIONS (
    nodes = 'os.invalid',
    index = 'orders_stage'
)
```
<!-- GENERATED:examples/sql/opensearch/sink.sql:END -->

## 性能

按分片或键统计耗时，避免热点键压垮单个节点。

## 安全

只授予所需方向的最小权限。使用凭据引用，日志和样本结果须脱敏。

## FAQ

用 indexId 固定文档标识，避免重放生成重复文档。核对时间格式与拒绝写入的条目。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 验证

对照[连接器矩阵](README.md)和本机 `bin/datatunnel plugins list` 的方向及状态。上方版本信息来自构件发现快照，未实测的版本与环境组合均未认证。先用隔离样本核对行数、空值和关键字段，再扩大范围。

---

[连接器](README.md) · [故障排查](../user-guide/troubleshooting.md)
