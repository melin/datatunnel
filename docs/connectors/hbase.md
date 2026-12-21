# HBase

[DataTunnel](../../README.md) › [手册](../README.md) › HBase

仅注册读取。指定 zookeeperQuorum 和 tableName，确认 Spark 端 HBase 依赖与列映射。

## 安装与能力

服务名 `hbase`，模块 [hbase](../../connectors/hbase/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。模块声明的依赖包括 `org.apache.logging.log4j:log4j-slf4j-impl:${log4j2.version}`、`org.apache.hbase.connectors.spark:hbase-spark:1.0.1`。

## 最小示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [读取示例](../../examples/sql/hbase/source.sql)

<!-- GENERATED:examples/sql/hbase/source.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('hbase') OPTIONS (
    tableName = 'orders',
    zookeeperQuorum = 'zk.invalid'
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/hbase/source.sql:END -->

## 数据核对与常见问题

先扫描小范围 RowKey，核对二进制字节序及列族缺失值。按 Region 分布观察热点。

先在隔离环境核对输出。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 方向与参数

以下为[包发现快照与字段约定](README.md)，校验列反映字段注解，初值取自声明。

<!-- GENERATED:options:BEGIN -->
**3.5**　—

**4.1**　—

### SOURCE · hbase

[HbaseDataTunnelSourceOption](../../connectors/hbase/src/main/java/com/superior/datatunnel/plugin/hbase/HbaseDataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `tableName` | `String` | 非空 | `—` | 源表或目标表，例如 orders |
| `zookeeperQuorum` | `String` | 非空 | `"localhost"` | ZooKeeper 节点列表 |
<!-- GENERATED:options:END -->

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
