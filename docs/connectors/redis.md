# Redis

[DataTunnel](../../README.md) › [手册](../README.md) › Redis

## 简介

仅写。设置 table、keyColumn、valueColumn，先限制 maxPipelineSize，在隔离库验证键前缀。

<!-- GENERATED:service:BEGIN -->
## 版本

Spark 3.5 / Scala 2.12 · —

Spark 4.1 / Scala 2.13 · —

## 方向

sink
<!-- GENERATED:service:END -->

## 安装

服务名 `redis`，模块 [redis](../../connectors/redis/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。

## 依赖

模块声明的依赖包括 `redis.clients:jedis:${jedis.version}`、`com.redislabs:spark-redis_2.12:${spark-redis.version}`。

## 驱动

检查插件私有依赖。缺类时先核对模块版本，避免向 Spark 全局目录复制依赖。

<!-- GENERATED:options:BEGIN -->
## Source

此服务未注册该方向。

## Sink

校验列取自字段注解，初值取自声明。

### SINK · redis

[RedisDataTunnelSinkOption](../../connectors/redis/src/main/java/com/superior/datatunnel/plugin/redis/RedisDataTunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `user` | `String` | 按场景 | `—` | 连接用户引用 |
| `password` | `String` | 按场景 | `—` | 口令引用，禁止明文 |
| `host` | `String` | 非空 | `—` | 可从执行节点访问的主机 |
| `port` | `Integer` | 非空 | `6379` | 服务端口，按实例指定 |
| `database` | `int` | 按场景 | `0` | 数据库名或 Redis 库号 |
| `table` | `String` | 非空 | `—` | 目标表前缀 |
| `keyColumn` | `String` | 非空 | `—` | 生成键的列名 |
| `valueColumn` | `String` | 按场景 | `—` | 指定 redis value 列值，如果valueColumn不设置，value 等于 Row json 字符串 |
| `timeout` | `int` | 按场景 | `2000` | 连接超时毫秒数 |
| `sslEnabled` | `boolean` | 按场景 | `false` | 是否启用 TLS |
| `ttl` | `int` | 按场景 | `0` | 过期时间，按服务核实单位 |
| `maxPipelineSize` | `int` | 按场景 | `100` | 流水线批量上限 |
| `iteratorGroupingSize` | `int` | 按场景 | `1000` | 迭代器分组大小 |
<!-- GENERATED:options:END -->

## 类型

用缺失键、空值和混合类型样本检查字段映射，注意键的编码。

## 示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [写入示例](../../examples/sql/redis/sink.sql)

<!-- GENERATED:examples/sql/redis/sink.sql:BEGIN -->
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

SINK('redis') OPTIONS (
    host = 'redis.invalid',
    table = 'orders_stage',
    keyColumn = 'id',
    valueColumn = 'amount'
)
```
<!-- GENERATED:examples/sql/redis/sink.sql:END -->

## 性能

按分片或键统计耗时，避免热点键压垮单个节点。

## 安全

只授予所需方向的最小权限。使用凭据引用，日志和样本结果须脱敏。

## FAQ

同键可能覆盖。核对 TTL、空值序列化和业务键冲突，不能只看库内总键数。

出现超时或部分成功时先冻结调度，按[恢复步骤](../user-guide/synchronization.md)对账。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 验证

对照[连接器矩阵](README.md)和本机 `bin/datatunnel plugins list` 的方向及状态。上方版本信息来自构件发现快照，未实测的版本与环境组合均未认证。先用隔离样本核对行数、空值和关键字段，再扩大范围。

---

[连接器](README.md) · [故障排查](../user-guide/troubleshooting.md)
