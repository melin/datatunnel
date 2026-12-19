# 06 · 连接器架构与开发协议

[规划首页](README.md) · [决策索引](16-decision-records.md) · 已确认规划，非当前发行说明

## 从名称到实例

现有 [Bee ExtensionLoader](../../common/src/main/java/com/superior/datatunnel/common/util/DatatunnelUtils.java) 和 [JDBC 服务描述](../../connectors/jdbc/src/main/resources/META-INF/services/com.superior.datatunnel.api.DataTunnelSink) 通过兼容适配器进入 Registry。新插件以字符串标识，SQL、HELP、JSON 和 SDK 都走同一查找逻辑。

1. 启动时读取描述文件，先检查 API 范围、Spark 目标、Scala 后缀、依赖与加载方向。
2. 规范化名称和别名。不同实现争用同一名称时显示双方来源并拒绝加载，避免依赖类路径顺序。
3. 静态校验取描述信息，运行前再结合目标表、键、权限和版本推导实际能力。
4. 实例化本次任务需要的接口。旧插件使用原 API 能表达的能力，未知能力不默认放行。保留 DataSourceType 兼容入口，新标识不经过 valueOf。

## 描述协议示例

以下是开发模板的最小示意。版本范围与参数值用于说明结构，不是认证结果。

```json
{
  "identifier": "sampledb",
  "aliases": ["sample-db"],
  "pluginVersion": "5.0.0",
  "apiRange": "[5.0,6.0)",
  "spark": "4.1",
  "scalaBinary": "2.13",
  "capabilities": ["BATCH_READ", "GET_SCHEMA"],
  "options": [
    {"name": "tableName", "type": "string", "required": true},
    {"name": "fetchSize", "type": "integer", "min": 1, "defaultValue": 1000}
  ]
}
```

描述还应覆盖读写方向、外部驱动、许可证、国际化标签、分组、敏感字段、枚举、条件显示和必填、废弃与起始版本。参数定义生成 HELP、JSON Schema、UI 描述、Markdown 和静态校验。类型和范围由 Schema 表达，连接状态及表约束由运行时验证。旧 Bean 注解缺失时标为未知并补测试。

## 能力与接口分离

| 接口组合 | 典型能力 | 动态检查 |
|---|---|---|
| BatchSource / BatchSink | BATCH_READ、BATCH_WRITE、APPEND | 源可读、列和目标类型兼容 |
| StreamingSource / StreamingSink | STREAM_READ、STREAM_WRITE | 普通 Kafka 格式、checkpoint、目标版本 |
| MetadataProvider / SchemaEvolutionProvider | LIST_TABLES、GET_SCHEMA、CREATE_TABLE、SCHEMA_EVOLUTION | 当前 Catalog 和 DDL 能力 |
| IncrementalSource / SnapshotSource | WATERMARK_READ、SNAPSHOT_READ | 位点类型、快照是否存在、增量操作范围 |
| BulkLoadSink / UpsertSink / DeleteByKeyProvider | BULK_LOAD、UPSERT、DELETE_BY_KEY | 批量接口、唯一键、删除保护 |
| CommitProvider / ValidationProvider | ATOMIC_COMMIT、SAFE_OVERWRITE、IDEMPOTENT_WRITE | 发布范围、去重键、凭证查询和可重试性 |

声明和实际接口互相校验。仅写 Log 不需要空的读取实现。MySQL 声明 UPSERT 后，目标没有匹配唯一约束仍须拒绝。以 `EXPLAIN` 展示最终选择及未选原因。

## 连接器分工

- **JDBC Core** 共享连接预算、读取、分片、批处理和类型转换。Dialect SPI 管理标识符、元数据、主键、原生分片、Upsert、Bulk Load 与发布。多个数据库名称可复用一个实现。
- **File** 将 StorageProvider 和 FormatProvider 分离。存储层负责列举、打开、发布和文件身份，格式层处理 CSV、JSON、Parquet、ORC、Excel 等。按组合测试随机访问、压缩、可分片与写入限制，保留旧别名。
- **Paimon、Iceberg** 独立提供 Catalog、批读写、快照与后续演进。共享通用接口，不将湖表实现放入 Kafka 模块。Delta 保持维护。普通 Kafka 消息路径通过统一接口连接目标。
- **Doris、StarRocks、ClickHouse** 保留专用高速接口，按上游适配版本独立认证。

## 安装和依赖

目标目录为 `bin/`、`conf/`、`lib/`、`connectors/<id>/`、`drivers/<vendor>/`。目标 CLI 提供离线 `datatunnel-plugin install <zip>`、`list`、`info`、`verify`。提交前解析插件清单并分发至 Driver 和 Executor。已启动 Spark SQL Session 需要预装插件，首期不支持热更新。

| 依赖 | 策略 |
|---|---|
| Spark、Scala、Hadoop、日志门面、DataTunnel API | 使用匹配的共享类型，不重复装载 |
| 私有 HTTP 或工具库 | 优先版本治理，确有冲突时局部 Shade，检查服务描述和反射入口 |
| Spark 原生 DataSource、湖表 Runtime | 锁定对应版本，提交前拒绝重复或不同二进制版本 |
| JDBC 驱动 | 按许可单独提供，必要时受控隔离，验证 Executor 可用和任务结束后释放 |

## 长期维护与开发验收

Tier 1 包括四种核心关系库、Spark/Hive、Paimon、Iceberg、Doris、StarRocks、ClickHouse、HDFS、S3 系存储和 SFTP。Tier 2 重点按需求增强国产数据库、云数仓、MongoDB、HBase、Cassandra、Kafka、Delta、HTTP 和 OpenSearch。Redis、Elasticsearch、DB2、HANA、Greenplum 等按 Tier 3 维护或实验。等级不等同于[首版认证](03-product-roadmap.md)。

第三方开发者从 SDK 模板开始，实现最小接口和描述，注册 SPI，运行对应 TCK，打包后在空白环境离线安装。验收时要求无需改动 Core 即可通过 HELP 查询并真实读写，重复别名、缺依赖、错误 Scala 版本均能在启动前诊断。

下一篇 · [SQL DSL、JobSpec 与开发接口](07-sql-dsl.md)
