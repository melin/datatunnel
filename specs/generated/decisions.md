# 历史决策、风险和场景 · 全部版本

[使用说明](../README.md) · 自动生成。用例关联不代表测试通过，历史证据不一定适用于当前构件。

| 来源 | 分类 | 原文摘要 | 关联需求 |
|---|---|---|---|
| [Q1](../../docs/planning/16-decision-records.md#L13) | 范围约束 | 引擎嵌入上层平台 | 保留原约束或决策 |
| [Q2](../../docs/planning/16-decision-records.md#L14) | 架构约束 | 单一 Spark 引擎 | 保留原约束或决策 |
| [Q3](../../docs/planning/16-decision-records.md#L15) | 范围约束 | 数据库与湖仓优先 | 保留原约束或决策 |
| [Q4](../../docs/planning/16-decision-records.md#L16) | 管理决策 | 先保障生产正确性 | 保留原约束或决策 |
| [Q5](../../docs/planning/16-decision-records.md#L17) | 范围约束 | 首要用户为数据开发与平台研发 | 保留原约束或决策 |
| [Q6](../../docs/planning/16-decision-records.md#L23) | 需求依据 | Spark 3.5 与 4.1 两条正式线 | [NFR-COMPAT-001](../requirements/non-functional/compat/NFR-COMPAT-001.md) [NFR-SPARK-001](../requirements/non-functional/spark/NFR-SPARK-001.md) |
| [Q7](../../docs/planning/16-decision-records.md#L24) | 架构约束 | 单主干和独立 Adapter | [TR-BUILD-003](../requirements/technical/build/TR-BUILD-003.md) [TR-SPARK-001](../requirements/technical/spark/TR-SPARK-001.md) [TR-SPARK-002](../requirements/technical/spark/TR-SPARK-002.md) [TR-SPARK-003](../requirements/technical/spark/TR-SPARK-003.md) |
| [Q8](../../docs/planning/16-decision-records.md#L25) | 架构约束 | Java 优先，Scala 处理 Spark 扩展 | [NFR-SDK-001](../requirements/non-functional/sdk/NFR-SDK-001.md) |
| [Q9](../../docs/planning/16-decision-records.md#L26) | 管理决策 | 连接器分别维护兼容矩阵 | 保留原约束或决策 |
| [Q10](../../docs/planning/16-decision-records.md#L27) | 需求依据 | 产品与 Spark 版本解耦 | [TR-RELEASE-001](../requirements/technical/release/TR-RELEASE-001.md) |
| [Q11](../../docs/planning/16-decision-records.md#L33) | 需求依据 | 嵌入式引擎并保留 CLI | [FR-CLI-001](../requirements/functional/cli/FR-CLI-001.md) |
| [Q12](../../docs/planning/16-decision-records.md#L34) | 架构约束 | 坚持 Spark 单引擎 | [FR-CORE-003](../requirements/functional/core/FR-CORE-003.md) |
| [Q13](../../docs/planning/16-decision-records.md#L35) | 范围约束 | 数据开发和平台研发优先 | 保留原约束或决策 |
| [Q14](../../docs/planning/16-decision-records.md#L36) | 需求依据 | 数据库与湖仓双向同步 | [FR-SYNC-001](../requirements/functional/sync/FR-SYNC-001.md) |
| [Q15](../../docs/planning/16-decision-records.md#L37) | 需求依据 | 生产可靠性优先 | [FR-COMMIT-002](../requirements/functional/commit/FR-COMMIT-002.md) |
| [Q16](../../docs/planning/16-decision-records.md#L38) | 需求依据 | SQL、JSON、Java SDK 三入口 | [FR-JOB-001](../requirements/functional/job/FR-JOB-001.md) [FR-JOB-002](../requirements/functional/job/FR-JOB-002.md) |
| [Q17](../../docs/planning/16-decision-records.md#L39) | 需求依据 | 单源单目标为基础，扩展分流 | [FR-SYNC-002](../requirements/functional/sync/FR-SYNC-002.md) |
| [Q18](../../docs/planning/16-decision-records.md#L40) | 需求依据 | DataSourceProvider SPI | [FR-CORE-002](../requirements/functional/core/FR-CORE-002.md) |
| [Q19](../../docs/planning/16-decision-records.md#L46) | 需求依据 | FULL、INCREMENTAL、SNAPSHOT | [FR-INC-001](../requirements/functional/incremental/FR-INC-001.md) [FR-LAKE-003](../requirements/functional/lake/FR-LAKE-003.md) [FR-SYNC-001](../requirements/functional/sync/FR-SYNC-001.md) |
| [Q20](../../docs/planning/16-decision-records.md#L47) | 需求依据 | 托管增量或外部窗口 | [FR-INC-001](../requirements/functional/incremental/FR-INC-001.md) [FR-INC-002](../requirements/functional/incremental/FR-INC-002.md) [FR-INC-003](../requirements/functional/incremental/FR-INC-003.md) |
| [Q21](../../docs/planning/16-decision-records.md#L48) | 需求依据 | 整库逐表映射和独立进度 | [FR-DBS-001](../requirements/functional/dbs/FR-DBS-001.md) [FR-SYNC-001](../requirements/functional/sync/FR-SYNC-001.md) |
| [Q22](../../docs/planning/16-decision-records.md#L49) | 需求依据 | 统一 Schema 与安全演进 | [FR-SCHEMA-001](../requirements/functional/schema/FR-SCHEMA-001.md) |
| [Q23](../../docs/planning/16-decision-records.md#L50) | 范围约束 | 明确不支持 CDC | 保留原约束或决策 |
| [Q24](../../docs/planning/16-decision-records.md#L51) | 需求依据 | 四级保障与能力验证 | [FR-COMMIT-001](../requirements/functional/commit/FR-COMMIT-001.md) [FR-CONN-002](../requirements/functional/connector/FR-CONN-002.md) [FR-PLAN-001](../requirements/functional/plan/FR-PLAN-001.md) [NFR-REC-001](../requirements/non-functional/recovery/NFR-REC-001.md) [NFR-REC-002](../requirements/non-functional/recovery/NFR-REC-002.md) |
| [Q25](../../docs/planning/16-decision-records.md#L52) | 需求依据 | SAFE_OVERWRITE | [FR-COMMIT-001](../requirements/functional/commit/FR-COMMIT-001.md) [FR-COMMIT-002](../requirements/functional/commit/FR-COMMIT-002.md) |
| [Q26](../../docs/planning/16-decision-records.md#L53) | 需求依据 | 作业级源端保护 | [FR-DISTCP-001](../requirements/functional/distcp/FR-DISTCP-001.md) [NFR-PERF-002](../requirements/non-functional/perf/NFR-PERF-002.md) |
| [Q27](../../docs/planning/16-decision-records.md#L54) | 需求依据 | VALIDATE 和 EXPLAIN | [FR-PLAN-001](../requirements/functional/plan/FR-PLAN-001.md) [FR-SQL-003](../requirements/functional/sql/FR-SQL-003.md) |
| [Q28](../../docs/planning/16-decision-records.md#L55) | 需求依据 | 保留普通 Kafka 消息同步 | [FR-KAFKA-001](../requirements/functional/kafka/FR-KAFKA-001.md) [FR-KAFKA-002](../requirements/functional/kafka/FR-KAFKA-002.md) |
| [Q29](../../docs/planning/16-decision-records.md#L56) | 需求依据 | 逻辑删除、安全覆盖与可选对账 | [FR-SCHEMA-001](../requirements/functional/schema/FR-SCHEMA-001.md) [NFR-REC-002](../requirements/non-functional/recovery/NFR-REC-002.md) |
| [Q30](../../docs/planning/16-decision-records.md#L62) | 需求依据 | StateStore SPI，内置文件和 JDBC | [FR-STATE-001](../requirements/functional/state/FR-STATE-001.md) |
| [Q31](../../docs/planning/16-decision-records.md#L63) | 需求依据 | Job、Run、Task、Attempt | [FR-CORE-001](../requirements/functional/core/FR-CORE-001.md) |
| [Q32](../../docs/planning/16-decision-records.md#L64) | 需求依据 | 默认单 Application，平台可分组 | [FR-DBS-001](../requirements/functional/dbs/FR-DBS-001.md) |
| [Q33](../../docs/planning/16-decision-records.md#L65) | 需求依据 | 表级并发与独立重试 | [FR-CORE-001](../requirements/functional/core/FR-CORE-001.md) [FR-DBS-001](../requirements/functional/dbs/FR-DBS-001.md) |
| [Q34](../../docs/planning/16-decision-records.md#L66) | 需求依据 | 同单元托管增量默认 REJECT 并发 | [FR-STATE-001](../requirements/functional/state/FR-STATE-001.md) |
| [Q35](../../docs/planning/16-decision-records.md#L67) | 需求依据 | 先表级后分区级恢复 | [FR-REC-001](../requirements/functional/recovery/FR-REC-001.md) [FR-REC-002](../requirements/functional/recovery/FR-REC-002.md) [NFR-REC-001](../requirements/non-functional/recovery/NFR-REC-001.md) |
| [Q36](../../docs/planning/16-decision-records.md#L68) | 需求依据 | 补数使用独立窗口 | [FR-INC-003](../requirements/functional/incremental/FR-INC-003.md) [FR-REC-001](../requirements/functional/recovery/FR-REC-001.md) |
| [Q37](../../docs/planning/16-decision-records.md#L69) | 需求依据 | 过程校验与结果核对 | [FR-DQ-001](../requirements/functional/dq/FR-DQ-001.md) [FR-DQ-002](../requirements/functional/dq/FR-DQ-002.md) |
| [Q38](../../docs/planning/16-decision-records.md#L70) | 需求依据 | 脏数据默认 FAIL，可 SKIP 或 REDIRECT | [FR-DQ-001](../requirements/functional/dq/FR-DQ-001.md) |
| [Q39](../../docs/planning/16-decision-records.md#L71) | 需求依据 | Metrics、Event、Listener SPI | [FR-OBS-001](../requirements/functional/obs/FR-OBS-001.md) [TR-SPARK-004](../requirements/technical/spark/TR-SPARK-004.md) |
| [Q40](../../docs/planning/16-decision-records.md#L72) | 需求依据 | 表级和直接字段血缘先行 | [FR-LINEAGE-001](../requirements/functional/lineage/FR-LINEAGE-001.md) |
| [Q41](../../docs/planning/16-decision-records.md#L78) | 需求依据 | 字符串标识与 Registry | [FR-CONN-001](../requirements/functional/connector/FR-CONN-001.md) [TR-CONN-001](../requirements/technical/connector/TR-CONN-001.md) |
| [Q42](../../docs/planning/16-decision-records.md#L79) | 需求依据 | Capability 静态声明与动态校验 | [FR-CONN-002](../requirements/functional/connector/FR-CONN-002.md) |
| [Q43](../../docs/planning/16-decision-records.md#L80) | 需求依据 | JDBC Core 加 Dialect SPI | [FR-JDBC-002](../requirements/functional/jdbc/FR-JDBC-002.md) [FR-JDBC-003](../requirements/functional/jdbc/FR-JDBC-003.md) [FR-JDBC-004](../requirements/functional/jdbc/FR-JDBC-004.md) [FR-JDBC-005](../requirements/functional/jdbc/FR-JDBC-005.md) [TR-JDBC-001](../requirements/technical/jdbc/TR-JDBC-001.md) [TR-SPARK-003](../requirements/technical/spark/TR-SPARK-003.md) |
| [Q44](../../docs/planning/16-decision-records.md#L81) | 需求依据 | 文件存储与格式拆分 | [FR-FILE-001](../requirements/functional/file/FR-FILE-001.md) [FR-FILE-002](../requirements/functional/file/FR-FILE-002.md) |
| [Q45](../../docs/planning/16-decision-records.md#L82) | 需求依据 | Paimon、Iceberg 独立插件 | [FR-LAKE-001](../requirements/functional/lake/FR-LAKE-001.md) [FR-LAKE-002](../requirements/functional/lake/FR-LAKE-002.md) [FR-LAKE-003](../requirements/functional/lake/FR-LAKE-003.md) |
| [Q46](../../docs/planning/16-decision-records.md#L83) | 需求依据 | 插件离线安装、启动时按需加载 | [TR-SDK-001](../requirements/technical/sdk/TR-SDK-001.md) |
| [Q47](../../docs/planning/16-decision-records.md#L84) | 需求依据 | 依赖治理、局部 Shade 和驱动隔离 | [TR-JDBC-001](../requirements/technical/jdbc/TR-JDBC-001.md) |
| [Q48](../../docs/planning/16-decision-records.md#L85) | 需求依据 | 参数元数据统一生成文档和校验 | [FR-SDK-001](../requirements/functional/sdk/FR-SDK-001.md) [FR-SDK-002](../requirements/functional/sdk/FR-SDK-002.md) |
| [Q49](../../docs/planning/16-decision-records.md#L86) | 需求依据 | 小接口组合与旧版适配器 | [FR-CONN-001](../requirements/functional/connector/FR-CONN-001.md) [FR-SDK-001](../requirements/functional/sdk/FR-SDK-001.md) [FR-SDK-002](../requirements/functional/sdk/FR-SDK-002.md) [TR-CONN-002](../requirements/technical/connector/TR-CONN-002.md) [TR-SDK-001](../requirements/technical/sdk/TR-SDK-001.md) |
| [Q50](../../docs/planning/16-decision-records.md#L87) | 需求依据 | 三级维护策略 | [FR-CONN-003](../requirements/functional/connector/FR-CONN-003.md) [FR-OLAP-001](../requirements/functional/olap/FR-OLAP-001.md) [TR-CONN-001](../requirements/technical/connector/TR-CONN-001.md) |
| [Q51](../../docs/planning/16-decision-records.md#L88) | 需求依据 | Connector TCK | [FR-CONN-003](../requirements/functional/connector/FR-CONN-003.md) [TR-SDK-001](../requirements/technical/sdk/TR-SDK-001.md) |
| [Q52](../../docs/planning/16-decision-records.md#L94) | 需求依据 | 兼容已有 DSL | [FR-DISTCP-001](../requirements/functional/distcp/FR-DISTCP-001.md) [FR-EXPORT-001](../requirements/functional/export/FR-EXPORT-001.md) [FR-FILE-001](../requirements/functional/file/FR-FILE-001.md) [FR-SQL-001](../requirements/functional/sql/FR-SQL-001.md) [FR-SQL-002](../requirements/functional/sql/FR-SQL-002.md) [FR-SQL-004](../requirements/functional/sql/FR-SQL-004.md) [NFR-COMPAT-002](../requirements/non-functional/compat/NFR-COMPAT-002.md) [TR-TEST-001](../requirements/technical/test/TR-TEST-001.md) |
| [Q53](../../docs/planning/16-decision-records.md#L95) | 需求依据 | 可选 Job Options | [FR-JOB-003](../requirements/functional/job/FR-JOB-003.md) [FR-SQL-003](../requirements/functional/sql/FR-SQL-003.md) |
| [Q54](../../docs/planning/16-decision-records.md#L96) | 范围约束 | 暂不建设持久化任务 DDL | 保留原约束或决策 |
| [Q55](../../docs/planning/16-decision-records.md#L97) | 需求依据 | 版本化 JobSpec 及 JSON 协议 | [FR-JOB-001](../requirements/functional/job/FR-JOB-001.md) [FR-JOB-002](../requirements/functional/job/FR-JOB-002.md) [FR-JOB-003](../requirements/functional/job/FR-JOB-003.md) |
| [Q56](../../docs/planning/16-decision-records.md#L98) | 需求依据 | MAPPING 显式字段投影 | [FR-SQL-004](../requirements/functional/sql/FR-SQL-004.md) [FR-SQL-005](../requirements/functional/sql/FR-SQL-005.md) |
| [Q57](../../docs/planning/16-decision-records.md#L99) | 需求依据 | 保留字符串并增加 TRANSFORM 子查询 | [FR-SQL-002](../requirements/functional/sql/FR-SQL-002.md) [FR-SQL-005](../requirements/functional/sql/FR-SQL-005.md) |
| [Q58](../../docs/planning/16-decision-records.md#L100) | 需求依据 | 连续 SINK 加独立 WHERE | [FR-SYNC-002](../requirements/functional/sync/FR-SYNC-002.md) |
| [Q59](../../docs/planning/16-decision-records.md#L101) | 需求依据 | ParameterResolver SPI | [FR-CORE-002](../requirements/functional/core/FR-CORE-002.md) |
| [Q60](../../docs/planning/16-decision-records.md#L102) | 需求依据 | 连接测试、预览、Schema Diff | [FR-DQ-002](../requirements/functional/dq/FR-DQ-002.md) [FR-SQL-003](../requirements/functional/sql/FR-SQL-003.md) |
| [Q61](../../docs/planning/16-decision-records.md#L103) | 需求依据 | 轻量 CLI 复用 SDK 和 spark-submit | [FR-CLI-001](../requirements/functional/cli/FR-CLI-001.md) |
| [Q62](../../docs/planning/16-decision-records.md#L104) | 需求依据 | 独立 ANTLR4 DSL 语法 | [FR-SQL-001](../requirements/functional/sql/FR-SQL-001.md) [NFR-COMPAT-002](../requirements/non-functional/compat/NFR-COMPAT-002.md) [TR-SPARK-001](../requirements/technical/spark/TR-SPARK-001.md) |
| [Q63](../../docs/planning/16-decision-records.md#L110) | 需求依据 | 规则驱动 ExecutionPlanner | [FR-PLAN-001](../requirements/functional/plan/FR-PLAN-001.md) [FR-PLAN-002](../requirements/functional/plan/FR-PLAN-002.md) |
| [Q64](../../docs/planning/16-decision-records.md#L111) | 需求依据 | JdbcSplitPlanner SPI | [FR-JDBC-001](../requirements/functional/jdbc/FR-JDBC-001.md) [FR-JDBC-002](../requirements/functional/jdbc/FR-JDBC-002.md) [FR-PLAN-002](../requirements/functional/plan/FR-PLAN-002.md) |
| [Q65](../../docs/planning/16-decision-records.md#L112) | 需求依据 | 大表默认避免精确 COUNT | [FR-PLAN-002](../requirements/functional/plan/FR-PLAN-002.md) [NFR-PERF-001](../requirements/non-functional/perf/NFR-PERF-001.md) |
| [Q66](../../docs/planning/16-decision-records.md#L113) | 需求依据 | 默认 BEST_EFFORT，严格快照按能力开放 | [FR-PLAN-002](../requirements/functional/plan/FR-PLAN-002.md) |
| [Q67](../../docs/planning/16-decision-records.md#L114) | 需求依据 | BulkLoadProvider SPI | [FR-JDBC-003](../requirements/functional/jdbc/FR-JDBC-003.md) [FR-JDBC-004](../requirements/functional/jdbc/FR-JDBC-004.md) [FR-JDBC-006](../requirements/functional/jdbc/FR-JDBC-006.md) |
| [Q68](../../docs/planning/16-decision-records.md#L115) | 需求依据 | 读、计算、写独立规划 | [FR-JDBC-006](../requirements/functional/jdbc/FR-JDBC-006.md) [NFR-PERF-002](../requirements/non-functional/perf/NFR-PERF-002.md) |
| [Q69](../../docs/planning/16-decision-records.md#L116) | 需求依据 | FIXED 和 AUTO 先行，后续 ADAPTIVE | [NFR-PERF-003](../requirements/non-functional/perf/NFR-PERF-003.md) |
| [Q70](../../docs/planning/16-decision-records.md#L117) | 需求依据 | 按表规模分类调度 | [FR-DBS-001](../requirements/functional/dbs/FR-DBS-001.md) |
| [Q71](../../docs/planning/16-decision-records.md#L118) | 需求依据 | 独立 FileDiscoveryProvider | [FR-FILE-003](../requirements/functional/file/FR-FILE-003.md) |
| [Q72](../../docs/planning/16-decision-records.md#L119) | 需求依据 | targetFileSize 与 fileCount 兼容 | [FR-FILE-003](../requirements/functional/file/FR-FILE-003.md) |
| [Q73](../../docs/planning/16-decision-records.md#L120) | 需求依据 | 缓存和可靠暂存分级选择 | [NFR-PERF-003](../requirements/non-functional/perf/NFR-PERF-003.md) [NFR-REC-002](../requirements/non-functional/recovery/NFR-REC-002.md) |
| [Q74](../../docs/planning/16-decision-records.md#L121) | 需求依据 | 独立 Benchmark 和回归调查 | [NFR-PERF-001](../requirements/non-functional/perf/NFR-PERF-001.md) [NFR-PERF-003](../requirements/non-functional/perf/NFR-PERF-003.md) [TR-TEST-002](../requirements/technical/test/TR-TEST-002.md) |
| [Q75](../../docs/planning/16-decision-records.md#L127) | 需求依据 | 原仓库新内核与渐进迁移 | [TR-BUILD-001](../requirements/technical/build/TR-BUILD-001.md) |
| [Q76](../../docs/planning/16-decision-records.md#L128) | 架构约束 | 分层模块、单向依赖 | 保留原约束或决策 |
| [Q77](../../docs/planning/16-decision-records.md#L129) | 架构约束 | 公共模型与平台协议纯 Java | [NFR-SDK-001](../requirements/non-functional/sdk/NFR-SDK-001.md) [TR-SPARK-004](../requirements/technical/spark/TR-SPARK-004.md) |
| [Q78](../../docs/planning/16-decision-records.md#L130) | 需求依据 | JDK 17 构建，保留存量 JDK 11 | [NFR-COMPAT-001](../requirements/non-functional/compat/NFR-COMPAT-001.md) |
| [Q79](../../docs/planning/16-decision-records.md#L131) | 需求依据 | Maven Wrapper、BOM 和双 Profile | [NFR-COMPAT-001](../requirements/non-functional/compat/NFR-COMPAT-001.md) [TR-BUILD-001](../requirements/technical/build/TR-BUILD-001.md) [TR-BUILD-002](../requirements/technical/build/TR-BUILD-002.md) [TR-BUILD-003](../requirements/technical/build/TR-BUILD-003.md) |
| [Q80](../../docs/planning/16-decision-records.md#L132) | 需求依据 | 采用独立产品版本 5.0.0 | [TR-RELEASE-001](../requirements/technical/release/TR-RELEASE-001.md) |
| [Q81](../../docs/planning/16-decision-records.md#L133) | 需求依据 | SQL、参数和语义优先兼容 | [NFR-COMPAT-002](../requirements/non-functional/compat/NFR-COMPAT-002.md) [TR-CONN-002](../requirements/technical/connector/TR-CONN-002.md) [TR-MIGRATION-001](../requirements/technical/migration/TR-MIGRATION-001.md) [TR-TEST-001](../requirements/technical/test/TR-TEST-001.md) |
| [Q82](../../docs/planning/16-decision-records.md#L134) | 架构约束 | 保留 GroupId 和 Extension 类名 | [TR-SPARK-002](../requirements/technical/spark/TR-SPARK-002.md) |
| [Q83](../../docs/planning/16-decision-records.md#L135) | 需求依据 | 分三批迁移 Connector | [FR-CONN-003](../requirements/functional/connector/FR-CONN-003.md) [FR-CORE-003](../requirements/functional/core/FR-CORE-003.md) [TR-CONN-001](../requirements/technical/connector/TR-CONN-001.md) |
| [Q84](../../docs/planning/16-decision-records.md#L136) | 需求依据 | 六层自动化测试 | [TR-TEST-001](../requirements/technical/test/TR-TEST-001.md) [TR-TEST-003](../requirements/technical/test/TR-TEST-003.md) |
| [Q85](../../docs/planning/16-decision-records.md#L137) | 需求依据 | Runtime、独立 Connector、Maven SDK | [TR-RELEASE-001](../requirements/technical/release/TR-RELEASE-001.md) |
| [Q86](../../docs/planning/16-decision-records.md#L138) | 需求依据 | 中文文档随版本发布 | [TR-RELEASE-002](../requirements/technical/release/TR-RELEASE-002.md) |
| [Q87](../../docs/planning/16-decision-records.md#L144) | 管理决策 | 5.0 聚焦新内核与兼容迁移 | 保留原约束或决策 |
| [Q88](../../docs/planning/16-decision-records.md#L145) | 需求依据 | 首版认证候选聚焦核心源和目标 | [FR-FILE-002](../requirements/functional/file/FR-FILE-002.md) [FR-JDBC-005](../requirements/functional/jdbc/FR-JDBC-005.md) [FR-LAKE-001](../requirements/functional/lake/FR-LAKE-001.md) [FR-LAKE-002](../requirements/functional/lake/FR-LAKE-002.md) [FR-OLAP-001](../requirements/functional/olap/FR-OLAP-001.md) |
| [Q89](../../docs/planning/16-decision-records.md#L146) | 需求依据 | 核心双版本同发，插件可分批 | [FR-EXPORT-001](../requirements/functional/export/FR-EXPORT-001.md) [NFR-SPARK-001](../requirements/non-functional/spark/NFR-SPARK-001.md) |
| [Q90](../../docs/planning/16-decision-records.md#L147) | 管理决策 | M0 至 M6 七个里程碑 | 保留原约束或决策 |
| [Q91](../../docs/planning/16-decision-records.md#L148) | 需求依据 | 正确性、兼容性和发行物为 GA 门槛 | [NFR-SPARK-001](../requirements/non-functional/spark/NFR-SPARK-001.md) [TR-RELEASE-002](../requirements/technical/release/TR-RELEASE-002.md) [TR-TEST-002](../requirements/technical/test/TR-TEST-002.md) [TR-TEST-003](../requirements/technical/test/TR-TEST-003.md) |
| [Q92](../../docs/planning/16-decision-records.md#L149) | 需求依据 | 历史版本维护与迁移窗口 | [TR-MIGRATION-001](../requirements/technical/migration/TR-MIGRATION-001.md) |
| [Q93](../../docs/planning/16-decision-records.md#L150) | 管理决策 | 5.1 至 5.5 分主题交付 | 保留原约束或决策 |
| [Q94](../../docs/planning/16-decision-records.md#L151) | 管理决策 | 里程碑驱动，暂不承诺日期 | 保留原约束或决策 |
| [Q95](../../docs/planning/16-decision-records.md#L152) | 管理决策 | 中文 Markdown 规划和设计交付 | [TR-RELEASE-002](../requirements/technical/release/TR-RELEASE-002.md) |
| [R01](../../docs/planning/02-current-state.md#L22) | 风险 | [JDBC 覆盖](../../connectors/jdbc/src/main/scala/com/superior/datatunnel/plugin/jdbc/support/DataTunnelJdbcRelationProvider.scala#L81) 先截断或删表重建，再写入 | [FR-COMMIT-001](../requirements/functional/commit/FR-COMMIT-001.md) [FR-COMMIT-002](../requirements/functional/commit/FR-COMMIT-002.md) |
| [R02](../../docs/planning/02-current-state.md#L23) | 风险 | [Iceberg 微批](../../connectors/kafka/src/main/scala/com/superior/datatunnel/plugin/kafka/util/IcebergForeachBatchFn.scala#L13) 未消费 batchId，追加直接 insertInto，按键去重未定义事件先后 | [FR-KAFKA-002](../requirements/functional/kafka/FR-KAFKA-002.md) |
| [R03](../../docs/planning/02-current-state.md#L24) | 风险 | [Kafka 返回 null](../../connectors/kafka/src/main/scala/com/superior/datatunnel/plugin/kafka/reader/KafkaDataTunnelSource.scala#L54) 后 [命令访问 schema](../../core/src/main/scala/org/apache/spark/sql/datatunnel/sql/DataTunnelExprCommand.scala#L154) | [FR-KAFKA-001](../requirements/functional/kafka/FR-KAFKA-001.md) |
| [R04](../../docs/planning/02-current-state.md#L25) | 风险 | [printMetrics](../../core/src/main/scala/org/apache/spark/sql/datatunnel/sql/DataTunnelExprCommand.scala#L165) 构造 map 未加入列表。另有 Spark Listener | [FR-OBS-001](../requirements/functional/obs/FR-OBS-001.md) [TR-SPARK-004](../requirements/technical/spark/TR-SPARK-004.md) |
| [R05](../../docs/planning/02-current-state.md#L26) | 风险 | [Oracle 分片](../../connectors/jdbc/src/main/java/com/superior/datatunnel/plugin/jdbc/JdbcDataTunnelSource.java#L498) 上界也读取 min_value | [FR-JDBC-001](../requirements/functional/jdbc/FR-JDBC-001.md) |
| [R06](../../docs/planning/02-current-state.md#L27) | 风险 | [JDBC 分片前统计](../../connectors/jdbc/src/main/java/com/superior/datatunnel/plugin/jdbc/JdbcDataTunnelSource.java#L345) 参数不齐时可能执行 COUNT、MIN、MAX | [NFR-PERF-001](../requirements/non-functional/perf/NFR-PERF-001.md) |
| [F01](../../docs/planning/13-testing-and-release.md#L24) | 场景 | 源端断连 | [NFR-REC-001](../requirements/non-functional/recovery/NFR-REC-001.md) |
| [F02](../../docs/planning/13-testing-and-release.md#L25) | 场景 | Executor 失败 | [NFR-REC-001](../requirements/non-functional/recovery/NFR-REC-001.md) |
| [F03](../../docs/planning/13-testing-and-release.md#L26) | 场景 | Driver 退出 | [FR-REC-001](../requirements/functional/recovery/FR-REC-001.md) [NFR-REC-001](../requirements/non-functional/recovery/NFR-REC-001.md) |
| [F04](../../docs/planning/13-testing-and-release.md#L27) | 场景 | 安全覆盖中断 | [FR-COMMIT-001](../requirements/functional/commit/FR-COMMIT-001.md) [FR-COMMIT-002](../requirements/functional/commit/FR-COMMIT-002.md) |
| [F05](../../docs/planning/13-testing-and-release.md#L28) | 场景 | 多表与多目标 | [FR-DBS-001](../requirements/functional/dbs/FR-DBS-001.md) [FR-SYNC-002](../requirements/functional/sync/FR-SYNC-002.md) |
| [F06](../../docs/planning/13-testing-and-release.md#L29) | 场景 | 并发与补数 | [FR-STATE-001](../requirements/functional/state/FR-STATE-001.md) |
| [F07](../../docs/planning/13-testing-and-release.md#L30) | 场景 | 兼容路径 | [FR-KAFKA-002](../requirements/functional/kafka/FR-KAFKA-002.md) |
| [DEV1](../../docs/planning/dev-decisions.md#L7) | 管理决策 | FRS 任务流转与追溯 | [TR-DEV-001](../requirements/technical/dev/TR-DEV-001.md) |
| [DEV2](../../docs/planning/dev-decisions.md#L8) | 管理决策 | Git 提交关联需求 | [TR-DEV-002](../requirements/technical/dev/TR-DEV-002.md) |
| [DEV3](../../docs/planning/dev-decisions.md#L9) | 管理决策 | Codex 需求驱动研发 | [TR-DEV-003](../requirements/technical/dev/TR-DEV-003.md) |
| [DEV4](../../docs/planning/dev-decisions.md#L10) | 管理决策 | 研发质量门禁 | [TR-DEV-004](../requirements/technical/dev/TR-DEV-004.md) |
| [DEV5](../../docs/planning/dev-decisions.md#L11) | 管理决策 | 规格与研发报告一致性 | [TR-DEV-005](../requirements/technical/dev/TR-DEV-005.md) |
| [Q96](../../docs/planning/16-decision-records.md#L153) | 管理决策 | 运行环境诊断 | [FR-CLI-002](../requirements/functional/cli/FR-CLI-002.md) |
| [Q97](../../docs/planning/16-decision-records.md#L154) | 管理决策 | 插件能力清单 | [FR-CLI-003](../requirements/functional/cli/FR-CLI-003.md) |
| [Q98](../../docs/planning/16-decision-records.md#L155) | 管理决策 | 发行版本识别 | [FR-CLI-004](../requirements/functional/cli/FR-CLI-004.md) |
| [Q99](../../docs/planning/16-decision-records.md#L156) | 管理决策 | 分环境配置 | [FR-CLI-005](../requirements/functional/cli/FR-CLI-005.md) |
| [Q100](../../docs/planning/16-decision-records.md#L157) | 管理决策 | 统一错误码与排障指南 | [FR-OBS-002](../requirements/functional/obs/FR-OBS-002.md) |
| [Q101](../../docs/planning/16-decision-records.md#L158) | 管理决策 | GitHub Actions 候选发行物构建 | [TR-RELEASE-003](../requirements/technical/release/TR-RELEASE-003.md) |
| [GOV1](../../docs/planning/branch-decisions.md#L7) | 管理决策 | 分支生命周期 | [TR-DEV-006](../requirements/technical/dev/TR-DEV-006.md) |
| [GOV2](../../docs/planning/branch-decisions.md#L8) | 管理决策 | 纯合并提交追溯 | [TR-DEV-007](../requirements/technical/dev/TR-DEV-007.md) |
| [GOV3](../../docs/planning/branch-decisions.md#L9) | 管理决策 | 统一合并门禁 | [TR-DEV-008](../requirements/technical/dev/TR-DEV-008.md) |
| [GOV4](../../docs/planning/branch-decisions.md#L10) | 管理决策 | 补丁回移与紧急修复 | [TR-DEV-009](../requirements/technical/dev/TR-DEV-009.md) |
| [GOV5](../../docs/planning/branch-decisions.md#L11) | 管理决策 | Codex 研发授权 | [TR-DEV-010](../requirements/technical/dev/TR-DEV-010.md) |
| [GOV6](../../docs/planning/branch-decisions.md#L12) | 管理决策 | 产品版本和标签 | [TR-RELEASE-004](../requirements/technical/release/TR-RELEASE-004.md) |
| [GOV7](../../docs/planning/branch-decisions.md#L13) | 管理决策 | 版本支持与构件推广 | [TR-RELEASE-005](../requirements/technical/release/TR-RELEASE-005.md) |
| [DOC1](../../docs/planning/documentation-decisions.md#L7) | 管理决策 | 首页与历史迁移 | [TR-DOC-001](../requirements/technical/documentation/TR-DOC-001.md) |
| [DOC2](../../docs/planning/documentation-decisions.md#L8) | 管理决策 | 构建与安装 | [TR-DOC-002](../requirements/technical/documentation/TR-DOC-002.md) |
| [DOC3](../../docs/planning/documentation-decisions.md#L9) | 管理决策 | 作业与语法手册 | [TR-DOC-003](../requirements/technical/documentation/TR-DOC-003.md) |
| [DOC4](../../docs/planning/documentation-decisions.md#L10) | 管理决策 | 连接器指南 | [TR-DOC-004](../requirements/technical/documentation/TR-DOC-004.md) |
| [DOC5](../../docs/planning/documentation-decisions.md#L11) | 管理决策 | 连接器元数据 | [TR-DOC-005](../requirements/technical/documentation/TR-DOC-005.md) |
| [DOC6](../../docs/planning/documentation-decisions.md#L12) | 管理决策 | 可验证示例 | [TR-DOC-006](../requirements/technical/documentation/TR-DOC-006.md) |
| [DOC7](../../docs/planning/documentation-decisions.md#L13) | 管理决策 | 文档质量门禁 | [TR-DOC-007](../requirements/technical/documentation/TR-DOC-007.md) |
| [DOC8](../../docs/planning/documentation-decisions.md#L14) | 管理决策 | 研发文档同步 | [TR-DOC-008](../requirements/technical/documentation/TR-DOC-008.md) |
| [PROPOSAL](../../specs/README.md) | 提案 | 未归入既有决策的新提案 | 保留原约束或决策 |
