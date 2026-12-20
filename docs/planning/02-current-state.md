# 02 · 现有能力与技术债务

[规划首页](README.md) · [决策索引](16-decision-records.md) · 源码基线 17b95d3

本章来自源码、构建配置和本地接口核对。未在生产数据库上执行故障注入，未重新认证现有发行包。下文将代码事实与潜在影响分开记录。

## 功能盘点

| 路径 | 已有实现和边界 | 源码依据 |
|---|---|---|
| SQL 扩展 | 通过 SparkSessionExtensions 注入解析器，支持 SOURCE、TRANSFORM、SINK、CTE、HELP。先走外部语法，解析报错时不一定能委托原生 Spark | [扩展](../../core/src/main/scala/com/superior/datatunnel/core/DataTunnelExtensions.scala#L11)、[解析](../../core/src/main/scala/com/superior/datatunnel/core/DataTunnelSqlParser.scala#L34) |
| 参数与字段 | Option Bean 和校验注解已使用。等长显式 columns 按位置改名，星号另有分支。TRANSFORM 依赖 sourceTempView | [映射](../../common/src/main/java/com/superior/datatunnel/common/util/CommonUtils.java#L121)、[执行命令](../../core/src/main/scala/org/apache/spark/sql/datatunnel/sql/DataTunnelExprCommand.scala#L128) |
| JDBC | 支持自定义 query、条件过滤、分片、多表合并、批量导入。多表匹配后 unionAll，适用于同构分表合并，无法据此承诺逐表整库复制 | [读取](../../connectors/jdbc/src/main/java/com/superior/datatunnel/plugin/jdbc/JdbcDataTunnelSource.java#L207)、[写入分派](../../connectors/jdbc/src/main/scala/com/superior/datatunnel/plugin/jdbc/support/DataTunnelJdbcRelationProvider.scala#L47) |
| 文件与导出 | S3 写入可按 fileCount 合并分区，Export 输出文件，DistCp 提供过滤和限速。限速器在各 Executor JVM 初始化 | [S3](../../connectors/s3/src/main/java/com/superior/datatunnel/plugin/s3/S3DataTunnelSink.java#L46)、[Export](../../core/src/main/scala/org/apache/spark/sql/datatunnel/sql/ExportTableCommand.scala)、[DistCp](../../distcp/src/main/scala/com/superior/datatunnel/distcp/HdfsDistCpAction.scala#L105) |
| Kafka | JSON、Text 普通消息可分派到湖表、Kafka、Log 和部分 OLAP。存在 checkpoint。文档列出的 Hudi 未出现在当前写入分派中 | [Reader](../../connectors/kafka/src/main/scala/com/superior/datatunnel/plugin/kafka/reader/KafkaDataTunnelSource.scala#L30)、[文档](https://github.com/melin/datatunnel/blob/17b95d36290e47250f773a0cea7c3714e197cd62/doc/kafka.md) |
| 插件 | Bee ExtensionLoader 按名称查找实现。命令先执行枚举转换，第三方名称仅注册 JAR 仍可能失败 | [发现](../../common/src/main/java/com/superior/datatunnel/common/util/DatatunnelUtils.java#L11)、[枚举](../../api/src/main/java/com/superior/datatunnel/api/DataSourceType.java)、[帮助](../../core/src/main/scala/org/apache/spark/sql/datatunnel/sql/DataTunnelHelpCommand.scala#L51) |

## 需建立回归用例的风险

| 编号 | 代码事实 | 潜在影响与验收方法 |
|---|---|---|
| R01 | [JDBC 覆盖](../../connectors/jdbc/src/main/scala/com/superior/datatunnel/plugin/jdbc/support/DataTunnelJdbcRelationProvider.scala#L81) 先截断或删表重建，再写入 | 中断可能留下空表或半表。注入首分片后失败，旧数据与依赖应保留，无法保障时预检拒绝安全模式 |
| R02 | [Iceberg 微批](../../connectors/kafka/src/main/scala/com/superior/datatunnel/plugin/kafka/util/IcebergForeachBatchFn.scala#L13) 未消费 batchId，追加直接 insertInto，按键去重未定义事件先后 | 重放可能重复，同键多版本选择不确定。重放同批并核对最终键值，明确各路径保证 |
| R03 | [Kafka 返回 null](../../connectors/kafka/src/main/scala/com/superior/datatunnel/plugin/kafka/reader/KafkaDataTunnelSource.scala#L54) 后 [命令访问 schema](../../core/src/main/scala/org/apache/spark/sql/datatunnel/sql/DataTunnelExprCommand.scala#L154) | 正常停流可能报错。验证主动停止与故障退出的状态区别 |
| R04 | [printMetrics](../../core/src/main/scala/org/apache/spark/sql/datatunnel/sql/DataTunnelExprCommand.scala#L165) 构造 map 未加入列表。另有 Spark Listener | 该处输出空列表。并发两个作业检查归属和重试计数，不能将 Listener 总数当成已提交行数 |
| R05 | [Oracle 分片](../../connectors/jdbc/src/main/java/com/superior/datatunnel/plugin/jdbc/JdbcDataTunnelSource.java#L498) 上界也读取 min_value | 可能退化到单分片。用上下界不同、空表、单行数据验证实际分片与覆盖范围 |
| R06 | [JDBC 分片前统计](../../connectors/jdbc/src/main/java/com/superior/datatunnel/plugin/jdbc/JdbcDataTunnelSource.java#L345) 参数不齐时可能执行 COUNT、MIN、MAX | 规划本身可能造成高负载。记录查询次数和耗时，验证禁用高成本统计仍不漏行 |

## 交付差距

[根 POM](../../pom.xml#L8) 为 3.5.0，Spark 属性为 3.5.8。[子模块](../../core/pom.xml#L8) 引用 4.2.0 父工程。此前离线校验读取了本地缓存父 POM，停在 Spotless 插件 API 兼容错误。该结果不能证明干净环境可构建，也没有证明所有环境都会失败。

[连接器聚合](../../connectors/pom.xml) 启用 17 个模块，[发行配置](../../assembly/pom.xml) 直接启用 9 个连接器依赖。数量差异不能直接推导最终可用插件清单。需从实际安装包验证 SPI、读写方向、缺失依赖和样例。现有 [构建指引](https://github.com/melin/datatunnel/blob/17b95d36290e47250f773a0cea7c3714e197cd62/build.md#L6) 跳过测试，Git 跟踪的测试主要集中于 DistCp 和 MaxCompute，未发现常见仓库内 CI 定义，外部流水线情况未知。

本仓库未发现完整的托管增量位点、统一安全发布协议、表级恢复或独立可视化产品实现。平台侧已有能力不据此推断。先执行 [M0](15-development-plan.md) 冻结基线，再修改实现。

下一篇 · [版本路线图](03-product-roadmap.md)
