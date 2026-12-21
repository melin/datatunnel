# Elasticsearch

[DataTunnel](../../README.md) › [手册](../README.md) › Elasticsearch

配置 nodes、port 和 resource，按索引映射选择字段。查询前检查别名实际指向。

## 安装与能力

服务名 `elasticsearch`，模块 [elasticsearch](../../connectors/elasticsearch/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。模块声明的依赖包括 `org.elasticsearch:elasticsearch-spark-30_${scala.bin.version}:${spark-elasticsearch.version}`。

## 最小示例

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

## 数据核对与常见问题

先确定 indexKey。对日期、数组和动态字段做回读验证，刷新后按文档 ID 比对，批次部分失败逐项核查。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 方向与参数

以下为[包发现快照与字段约定](README.md)，校验列反映字段注解，初值取自声明。

<!-- GENERATED:options:BEGIN -->
**3.5**　—

**4.1**　—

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

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
