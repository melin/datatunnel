# HBase

[DataTunnel](../../README.md) › [手册](../README.md) › HBase

## 简介

仅注册读取。指定 zookeeperQuorum 和 tableName，确认 Spark 端 HBase 依赖与列映射。

<!-- GENERATED:service:BEGIN -->
## 版本

Spark 3.5 / Scala 2.12 · —

Spark 4.1 / Scala 2.13 · —

## 方向

source
<!-- GENERATED:service:END -->

## 安装

服务名 `hbase`，模块 [hbase](../../connectors/hbase/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。

## 依赖

模块声明的依赖包括 `org.apache.logging.log4j:log4j-slf4j-impl:${log4j2.version}`、`org.apache.hbase.connectors.spark:hbase-spark:1.0.1`。

## 驱动

检查插件私有依赖。缺类时先核对模块版本，避免向 Spark 全局目录复制依赖。

<!-- GENERATED:options:BEGIN -->
## Source

校验列取自字段注解，初值取自声明。

### SOURCE · hbase

[HbaseDataTunnelSourceOption](../../connectors/hbase/src/main/java/com/superior/datatunnel/plugin/hbase/HbaseDataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `tableName` | `String` | 非空 | `—` | 源表或目标表，例如 orders |
| `zookeeperQuorum` | `String` | 非空 | `"localhost"` | ZooKeeper 节点列表 |

## Sink

此服务未注册该方向。
<!-- GENERATED:options:END -->

## 类型

用缺失键、空值和混合类型样本检查字段映射，注意键的编码。

## 示例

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

## 性能

按分片或键统计耗时，避免热点键压垮单个节点。

## 安全

只授予所需方向的最小权限。使用凭据引用，日志和样本结果须脱敏。

## FAQ

先扫描小范围 RowKey，核对二进制字节序及列族缺失值。按 Region 分布观察热点。

先在隔离环境核对输出。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 验证

对照[连接器矩阵](README.md)和本机 `bin/datatunnel plugins list` 的方向及状态。上方版本信息来自构件发现快照，未实测的版本与环境组合均未认证。先用隔离样本核对行数、空值和关键字段，再扩大范围。

---

[连接器](README.md) · [故障排查](../user-guide/troubleshooting.md)
