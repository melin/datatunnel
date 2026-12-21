# Elasticsearch

[DataTunnel](../../README.md) › [手册](../README.md) › Elasticsearch

## 简介

配置 nodes、port 和 resource，按索引映射选择字段。查询前检查别名实际指向。

<!-- GENERATED:service:BEGIN -->
## 版本

Spark 3.5 / Scala 2.12 · —

Spark 4.1 / Scala 2.13 · —

## 方向

source / sink
<!-- GENERATED:service:END -->

## 安装

服务名 `elasticsearch`，模块 [elasticsearch](../../connectors/elasticsearch/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。

## 依赖

模块声明的依赖包括 `org.elasticsearch:elasticsearch-spark-30_${scala.bin.version}:${spark-elasticsearch.version}`。

## 驱动

检查插件私有依赖。缺类时先核对模块版本，避免向 Spark 全局目录复制依赖。

<!-- GENERATED:options:BEGIN -->
## Source

校验列取自字段注解，初值取自声明。

### SOURCE · elasticsearch

[ElasticsearchDataTunnelSourceOption](../../connectors/elasticsearch/src/main/java/com/superior/datatunnel/plugin/elasticsearch/ElasticsearchDataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `nodes` | `String` | 非空 | `"localhost"` | 服务节点列表 |
| `port` | `Integer` | 非空 | `9200` | 服务端口，按实例指定 |
| `resource` | `String` | 非空 | `—` | 索引资源名 |
| `query` | `String` | 按场景 | `—` | 源查询，使用数据源方言 |

## Sink

校验列取自字段注解，初值取自声明。

### SINK · elasticsearch

[ElasticsearchDataTunnelSinkOption](../../connectors/elasticsearch/src/main/java/com/superior/datatunnel/plugin/elasticsearch/ElasticsearchDataTunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `nodes` | `String` | 非空 | `"localhost"` | 服务节点列表 |
| `port` | `Integer` | 非空 | `9200` | 服务端口，按实例指定 |
| `resource` | `String` | 非空 | `—` | 索引资源名 |
| `indexKey` | `String` | 按场景 | `—` | 索引键列 |
<!-- GENERATED:options:END -->

## 类型

用缺失键、空值和混合类型样本检查字段映射，注意键的编码。

## 示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [读取示例](../../examples/sql/elasticsearch/source.sql)

<!-- GENERATED:examples/sql/elasticsearch/source.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('elasticsearch') OPTIONS (
    nodes = 'es.invalid',
    resource = 'orders'
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/elasticsearch/source.sql:END -->

### [写入示例](../../examples/sql/elasticsearch/sink.sql)

<!-- GENERATED:examples/sql/elasticsearch/sink.sql:BEGIN -->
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

SINK('elasticsearch') OPTIONS (
    nodes = 'es.invalid',
    resource = 'orders_stage'
)
```
<!-- GENERATED:examples/sql/elasticsearch/sink.sql:END -->

## 性能

按分片或键统计耗时，避免热点键压垮单个节点。

## 安全

只授予所需方向的最小权限。使用凭据引用，日志和样本结果须脱敏。

## FAQ

先确定 indexKey。对日期、数组和动态字段做回读验证，刷新后按文档 ID 比对，批次部分失败逐项核查。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 验证

对照[连接器矩阵](README.md)和本机 `bin/datatunnel plugins list` 的方向及状态。上方版本信息来自构件发现快照，未实测的版本与环境组合均未认证。先用隔离样本核对行数、空值和关键字段，再扩大范围。

---

[连接器](README.md) · [故障排查](../user-guide/troubleshooting.md)
