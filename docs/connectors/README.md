# 连接器矩阵

[DataTunnel](../../README.md) › [手册](../README.md) › 连接器矩阵

在安装根目录执行 `bin/datatunnel plugins list`，按名称和 READ / WRITE 分别查找服务。下表对照[固定构件清单](../../dev/release/plugins.md)。在源码提交 `000af494` 的两份开发构建中复查了对应方向与状态。当前安装以本机结果为准。

- L0 SOURCE_ONLY 表示仅有源码注册，表中 — 表示该运行线未发现。L1 DISCOVERED 只说明枚举到了服务。
- L2 LOADABLE 需要类和运行依赖成功加载。L3 INTEGRATION_TESTED 需要对应环境真实读写核对。L4 CERTIFIED 还需正式认证。这里不授予任何认证。
- MISSING_DRIVER 需补齐匹配驱动。UNVERIFIED 表示未认证。BLOCKED 表示尚有阻塞，尤其是 OSS、Doris、StarRocks 的真实验证。

<!-- GENERATED:matrix:BEGIN -->
| 服务 | 源码方向 | Spark 3.5 | Spark 4.1 |
| --- | --- | --- | --- |
| [cassandra](cassandra.md) | source / sink | — | — |
| [clickhouse](clickhouse.md) | source / sink | — | — |
| [cos](cos.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | READ (DISCOVERED) / WRITE (DISCOVERED) |
| [dameng](dameng.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | READ (DISCOVERED) / WRITE (DISCOVERED) |
| [db2](db2.md) | source / sink | READ (MISSING_DRIVER) / WRITE (MISSING_DRIVER) | READ (MISSING_DRIVER) / WRITE (MISSING_DRIVER) |
| [delta](delta.md) | sink | WRITE (DISCOVERED) | — |
| [doris](doris.md) | source / sink | — | — |
| [elasticsearch](elasticsearch.md) | source / sink | — | — |
| [feishu](feishu.md) | 注册异常 | — | — |
| [ftp](ftp.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | — |
| [gauss](gauss.md) | source / sink | READ (MISSING_DRIVER) / WRITE (MISSING_DRIVER) | READ (MISSING_DRIVER) / WRITE (MISSING_DRIVER) |
| [greenplum](greenplum.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | READ (DISCOVERED) / WRITE (DISCOVERED) |
| [hana](hana.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | READ (DISCOVERED) / WRITE (DISCOVERED) |
| [hashdata](hashdata.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | READ (DISCOVERED) / WRITE (DISCOVERED) |
| [hbase](hbase.md) | source | — | — |
| [hdfs](hdfs.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | READ (DISCOVERED) / WRITE (DISCOVERED) |
| [hive](hive.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | READ (DISCOVERED) / WRITE (DISCOVERED) |
| [iceberg](iceberg.md) | sink | WRITE (DISCOVERED) | — |
| [kafka](kafka.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | — |
| [kingbasees](kingbasees.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | READ (DISCOVERED) / WRITE (DISCOVERED) |
| [log](log.md) | sink | WRITE (DISCOVERED) | WRITE (DISCOVERED) |
| [maxcompute](maxcompute.md) | source / sink | — | — |
| [minio](minio.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | READ (DISCOVERED) / WRITE (DISCOVERED) |
| [mongodb](mongodb.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | — |
| [mysql](mysql.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | READ (DISCOVERED) / WRITE (DISCOVERED) |
| [oceanbase](oceanbase.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | READ (DISCOVERED) / WRITE (DISCOVERED) |
| [opensearch](opensearch.md) | source / sink | — | — |
| [oracle](oracle.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | READ (DISCOVERED) / WRITE (DISCOVERED) |
| [oss](oss.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | READ (DISCOVERED) / WRITE (DISCOVERED) |
| [paimon](paimon.md) | sink | WRITE (DISCOVERED) | — |
| [postgresql](postgresql.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | READ (DISCOVERED) / WRITE (DISCOVERED) |
| [redis](redis.md) | sink | — | — |
| [redshift](redshift.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | — |
| [s3](s3.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | READ (DISCOVERED) / WRITE (DISCOVERED) |
| [snowflake](snowflake.md) | source / sink | — | — |
| [spark](spark.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | READ (DISCOVERED) / WRITE (DISCOVERED) |
| [sqlserver](sqlserver.md) | source / sink | READ (DISCOVERED) / WRITE (DISCOVERED) | READ (DISCOVERED) / WRITE (DISCOVERED) |
| [starrocks](starrocks.md) | source / sink | — | — |
<!-- GENERATED:matrix:END -->

## 如何阅读参数

字段来自 SPI 实现的 getOptionClass 以及 Java 父类，包含声明初值。非空表示存在 NotNull、NotBlank 或 NotEmpty 注解，初值已满足时可省略。按场景表示还需检查运行时条件。— 表示无显式初值，getter 可能另算默认值。properties 使用带前缀的键，不能假定每个插件都接受任意参数。框架内部 dataSourceType、cteSql 不作为用户字段。

同名实现冲突要先排除。spark 与 hive 共用实现，minio、oss、cos 与 s3 共用实现但端点要求不同。JDBC 以数据库名注册，参见 [JDBC 公共规则](jdbc.md)。[配置示例](../examples/README.md)中的外部引用需由调用方安全注入。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
