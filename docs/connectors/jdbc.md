# JDBC 公共规则

[DataTunnel](../../README.md) › [手册](../README.md) › JDBC 公共规则

Connector SQL 使用具体服务名，例如 mysql。先安装驱动，按方言提供 jdbcUrl 或主机和端口，明确 databaseName 或 schemaName。用户名和口令由受信任的宿主注入。Job SQL 则通过 datasource 引用连接。

## 读取与切分

先用单表和少量列核对。非空 query 走独立查询路径，不要同时依赖表名展开。表名或模式名列表与正则可能匹配多张表，先查元数据并比较字段顺序、类型、精度和空值约束。

- fetchsize 控制单次抓取。按平均行宽估算内存。numPartitions 优先于 partitionRecordCount，后者默认 100000、读取时下限 10000。
- partitionColumn 选分布均匀、有索引的列。lowerBound / upperBound 用于切分，业务过滤使用 condition。单独核对 NULL、最小值、边界键和最大值。
- 源连接预算还要预留元数据查询和失败重试。按分片对比计数、不同键数、金额总和与逐键差异。

## 写入与恢复

先预建兼容的空表，显式 APPEND。不能依赖自动建表或自动变更列。batchsize 默认 1024。UPSERT 需要方言支持并核实 upsertKeyColumns 和实际唯一约束。BULKINSERT 另受驱动、平台、权限和临时文件约束，禁止同时 truncate。枚举存在不能证明方言实现可用。

> [!WARNING]
> 通用 JDBC 覆盖只允许受限 PostgreSQL 路径进入后续检查，要求原生 URL、truncate=true、无 preActions。其他情况在写前拒绝。禁止改用先清空再追加规避检查。postActions 失败也要先确认实际提交状态。

时区固定为 UTC，对 DECIMAL 比较精度和小数位，对中文和 NULL 单独验收。跨分区写入不能推断全局原子性。提交结果不明按[恢复流程](../user-guide/synchronization.md)处理。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
