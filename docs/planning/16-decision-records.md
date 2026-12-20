# 16 · 产品与架构决策记录

[规划首页](README.md) · [版本路线图](03-product-roadmap.md) · 已确认规划，非当前发行说明

本表按原编号保留讨论轨迹。Q1～Q5 是首轮提案，其有效范围以 Q11～Q15、Q23 等后续确认项为准。Q19 和 Q23 按最终意见记录。第九轮已跳过，没有为该轮补写未经讨论的结论。Q75 从第十轮开始，Q87 从第十一轮开始。

产品方向已确认，版本能力仍须经过实现与验收。若后续调整，应记录新结论、理由、受影响版本和替代关系，并同步更新对应设计及验收项。

## 初始定位提案

| 编号 | 结论 | 理由与限制 | 设计依据 |
|---|---|---|---|
| Q1 | 引擎嵌入上层平台 | 复用既有调度和管理体系，见 Q11 | [产品定位与边界](01-product-vision.md) |
| Q2 | 单一 Spark 引擎 | 保留 DataFrame 及 SQL 生态，见 Q12 | [Spark 双版本兼容设计](05-spark-compatibility.md) |
| Q3 | 数据库与湖仓优先 | 以双向流转为主，原提案的 CDC 方向由 Q23 排除 | [产品定位与边界](01-product-vision.md) |
| Q4 | 先保障生产正确性 | 重跑和覆盖的风险优先于数量扩张，见 Q15 | [版本路线图](03-product-roadmap.md) |
| Q5 | 首要用户为数据开发与平台研发 | 由平台服务低代码用户，见 Q13 | [产品定位与边界](01-product-vision.md) |

## Spark 与产品版本

| 编号 | 结论 | 理由与限制 | 设计依据 |
|---|---|---|---|
| Q6 | Spark 3.5 与 4.1 两条正式线 | 覆盖存量和主力环境，暂不正式支持 4.2 | [Spark 双版本兼容设计](05-spark-compatibility.md) |
| Q7 | 单主干和独立 Adapter | 避免双分支长期重复修复 | [工程重构与模块依赖](12-project-refactoring.md) |
| Q8 | Java 优先，Scala 处理 Spark 扩展 | 降低跨二进制版本的维护量 | [工程重构与模块依赖](12-project-refactoring.md) |
| Q9 | 连接器分别维护兼容矩阵 | 上游 Runtime 支持进度不同 | [Spark 双版本兼容设计](05-spark-compatibility.md) |
| Q10 | 产品与 Spark 版本解耦 | 同一版本交付两套包，具体编号见 Q80 | [版本路线图](03-product-roadmap.md) |

## 产品边界

| 编号 | 结论 | 理由与限制 | 设计依据 |
|---|---|---|---|
| Q11 | 嵌入式引擎并保留 CLI | 不重复建设上层管理系统 | [产品定位与边界](01-product-vision.md) |
| Q12 | 坚持 Spark 单引擎 | 直接复用 Catalyst、Catalog 和 DataFrame | [总体架构与执行流程](04-architecture.md) |
| Q13 | 数据开发和平台研发优先 | 向运维提供诊断，上层平台面向普通用户 | [产品定位与边界](01-product-vision.md) |
| Q14 | 数据库与湖仓双向同步 | 覆盖入湖、分发和异构同步 | [产品定位与边界](01-product-vision.md) |
| Q15 | 生产可靠性优先 | 防止已知数据损坏风险进入正式发行 | [版本路线图](03-product-roadmap.md) |
| Q16 | SQL、JSON、Java SDK 三入口 | 共享校验与执行语义 | [SQL DSL、JobSpec 与开发接口](07-sql-dsl.md) |
| Q17 | 单源单目标为基础，扩展分流 | 多源关联复用 Spark SQL，避免自研 DAG | [总体架构与执行流程](04-architecture.md) |
| Q18 | DataSourceProvider SPI | 连接引用与任务分离，保留直接参数 | [SQL DSL、JobSpec 与开发接口](07-sql-dsl.md) |

## 同步模式与能力

| 编号 | 结论 | 理由与限制 | 设计依据 |
|---|---|---|---|
| Q19 | FULL、INCREMENTAL、SNAPSHOT | 按 Q23 从最初五种收敛为三种 | [同步模式、整库与 Schema](09-data-sync.md) |
| Q20 | 托管增量或外部窗口 | 兼顾自动恢复与现有调度 | [同步模式、整库与 Schema](09-data-sync.md) |
| Q21 | 整库逐表映射和独立进度 | 同构多表合并不能替代整库复制 | [同步模式、整库与 Schema](09-data-sync.md) |
| Q22 | 统一 Schema 与安全演进 | 自动兼容扩展须开启，危险变更阻断 | [同步模式、整库与 Schema](09-data-sync.md) |
| Q23 | 明确不支持 CDC | 取消日志采集、事件解析、动态路由和全量衔接 | [产品定位与边界](01-product-vision.md) |
| Q24 | 四级保障与能力验证 | 按输入、目标和提交边界声明 | [同步模式、整库与 Schema](09-data-sync.md) |
| Q25 | SAFE_OVERWRITE | 校验再发布，不允许静默降级 | [同步模式、整库与 Schema](09-data-sync.md) |
| Q26 | 作业级源端保护 | 连接、速率、超时及退避共同约束 | [性能规划与资源控制](10-performance.md) |
| Q27 | VALIDATE 和 EXPLAIN | 执行前暴露风险且不改目标 | [SQL DSL、JobSpec 与开发接口](07-sql-dsl.md) |
| Q28 | 保留普通 Kafka 消息同步 | 维护可靠性和兼容，暂不重点增强 | [产品定位与边界](01-product-vision.md) |
| Q29 | 逻辑删除、安全覆盖与可选对账 | 物理删除显式开启并限制比例 | [同步模式、整库与 Schema](09-data-sync.md) |

## 运行时与状态

| 编号 | 结论 | 理由与限制 | 设计依据 |
|---|---|---|---|
| Q30 | StateStore SPI，内置文件和 JDBC | 无状态任务无需数据库，平台可以扩展 | [运行时、状态与恢复](08-runtime-design.md) |
| Q31 | Job、Run、Task、Attempt | 分离长期身份、一次执行和重试 | [运行时、状态与恢复](08-runtime-design.md) |
| Q32 | 默认单 Application，平台可分组 | 复用资源并允许拆出超大表 | [运行时、状态与恢复](08-runtime-design.md) |
| Q33 | 表级并发与独立重试 | 默认 CONTINUE，部分成功需明确标识 | [运行时、状态与恢复](08-runtime-design.md) |
| Q34 | 同单元托管增量默认 REJECT 并发 | 避免位点竞争和过期实例提交 | [运行时、状态与恢复](08-runtime-design.md) |
| Q35 | 先表级后分区级恢复 | 分片按能力支持，暂不建设通用行级恢复 | [运行时、状态与恢复](08-runtime-design.md) |
| Q36 | 补数使用独立窗口 | 正常位点不变，重置要求显式操作 | [运行时、状态与恢复](08-runtime-design.md) |
| Q37 | 过程校验与结果核对 | 业务质量规则交外部平台 | [数据质量、指标与血缘](11-quality-and-observability.md) |
| Q38 | 脏数据默认 FAIL，可 SKIP 或 REDIRECT | 数量和比例阈值防止静默丢行 | [数据质量、指标与血缘](11-quality-and-observability.md) |
| Q39 | Metrics、Event、Listener SPI | 统一运行报告与外部订阅 | [数据质量、指标与血缘](11-quality-and-observability.md) |
| Q40 | 表级和直接字段血缘先行 | 复杂表达式后续增强，保留未知语义 | [数据质量、指标与血缘](11-quality-and-observability.md) |

## 连接器生态

| 编号 | 结论 | 理由与限制 | 设计依据 |
|---|---|---|---|
| Q41 | 字符串标识与 Registry | 第三方插件无需改核心枚举 | [连接器架构与开发协议](06-connector-architecture.md) |
| Q42 | Capability 静态声明与动态校验 | 实际表和环境决定本次可用性 | [连接器架构与开发协议](06-connector-architecture.md) |
| Q43 | JDBC Core 加 Dialect SPI | 复用连接、分片和数据库专有语义 | [连接器架构与开发协议](06-connector-architecture.md) |
| Q44 | 文件存储与格式拆分 | 避免每对协议与格式重复实现 | [连接器架构与开发协议](06-connector-architecture.md) |
| Q45 | Paimon、Iceberg 独立插件 | 解耦批量湖表与 Kafka 消息 | [连接器架构与开发协议](06-connector-architecture.md) |
| Q46 | 插件离线安装、启动时按需加载 | 控制类路径，无运行期热更新 | [连接器架构与开发协议](06-connector-architecture.md) |
| Q47 | 依赖治理、局部 Shade 和驱动隔离 | 确保 Spark 共享类型一致 | [连接器架构与开发协议](06-connector-architecture.md) |
| Q48 | 参数元数据统一生成文档和校验 | 减少表单与运行规则偏差 | [连接器架构与开发协议](06-connector-architecture.md) |
| Q49 | 小接口组合与旧版适配器 | 降低单向插件开发和迁移难度 | [连接器架构与开发协议](06-connector-architecture.md) |
| Q50 | 三级维护策略 | 长期投入与单次发布认证分开 | [连接器架构与开发协议](06-connector-architecture.md) |
| Q51 | Connector TCK | 按能力和实际发行物验证 | [测试、认证与发行](13-testing-and-release.md) |

## DSL 和用户接口

| 编号 | 结论 | 理由与限制 | 设计依据 |
|---|---|---|---|
| Q52 | 兼容已有 DSL | 用历史语料约束升级差异 | [SQL DSL、JobSpec 与开发接口](07-sql-dsl.md) |
| Q53 | 可选 Job Options | 跨连接器策略集中表达 | [SQL DSL、JobSpec 与开发接口](07-sql-dsl.md) |
| Q54 | 暂不建设持久化任务 DDL | 平台管理定义，引擎管理执行状态 | [SQL DSL、JobSpec 与开发接口](07-sql-dsl.md) |
| Q55 | 版本化 JobSpec 及 JSON 协议 | 在可表达范围内支持双向转换 | [SQL DSL、JobSpec 与开发接口](07-sql-dsl.md) |
| Q56 | MAPPING 显式字段投影 | 降低位置错配，保留旧 columns 语义 | [SQL DSL、JobSpec 与开发接口](07-sql-dsl.md) |
| Q57 | 保留字符串并增加 TRANSFORM 子查询 | 便于复杂 SQL 与临时视图隔离 | [SQL DSL、JobSpec 与开发接口](07-sql-dsl.md) |
| Q58 | 连续 SINK 加独立 WHERE | 允许重叠分流，分目标提交 | [SQL DSL、JobSpec 与开发接口](07-sql-dsl.md) |
| Q59 | ParameterResolver SPI | 区分参数来源并保护引用 | [SQL DSL、JobSpec 与开发接口](07-sql-dsl.md) |
| Q60 | 连接测试、预览、Schema Diff | 减少开发试错并限制副作用 | [SQL DSL、JobSpec 与开发接口](07-sql-dsl.md) |
| Q61 | 轻量 CLI 复用 SDK 和 spark-submit | 支持独立运行，不引入常驻服务 | [SQL DSL、JobSpec 与开发接口](07-sql-dsl.md) |
| Q62 | 独立 ANTLR4 DSL 语法 | 普通 SQL 与表达式交还 Spark | [SQL DSL、JobSpec 与开发接口](07-sql-dsl.md) |

## 性能与资源

| 编号 | 结论 | 理由与限制 | 设计依据 |
|---|---|---|---|
| Q63 | 规则驱动 ExecutionPlanner | 先保证策略可解释，再引入历史反馈 | [性能规划与资源控制](10-performance.md) |
| Q64 | JdbcSplitPlanner SPI | 分阶段覆盖时间、倾斜和专有分片 | [性能规划与资源控制](10-performance.md) |
| Q65 | 大表默认避免精确 COUNT | 降低规划压力，估算不作为正确性边界 | [性能规划与资源控制](10-performance.md) |
| Q66 | 默认 BEST_EFFORT，严格快照按能力开放 | 显式区分多连接读取时点 | [性能规划与资源控制](10-performance.md) |
| Q67 | BulkLoadProvider SPI | 将写入语义与实现策略分开 | [性能规划与资源控制](10-performance.md) |
| Q68 | 读、计算、写独立规划 | 匹配两端与计算资源差异 | [性能规划与资源控制](10-performance.md) |
| Q69 | FIXED 和 AUTO 先行，后续 ADAPTIVE | 调节前始终遵守硬上限 | [性能规划与资源控制](10-performance.md) |
| Q70 | 按表规模分类调度 | 减少小表开销并控制大表占用 | [性能规划与资源控制](10-performance.md) |
| Q71 | 独立 FileDiscoveryProvider | 以文件身份和完成标志管理增量 | [性能规划与资源控制](10-performance.md) |
| Q72 | targetFileSize 与 fileCount 兼容 | 控制小文件，原生维护交给湖表或平台 | [性能规划与资源控制](10-performance.md) |
| Q73 | 缓存和可靠暂存分级选择 | 防止把可丢失缓存误作恢复凭证 | [性能规划与资源控制](10-performance.md) |
| Q74 | 独立 Benchmark 和回归调查 | 用可复现实测约束性能声明 | [测试、认证与发行](13-testing-and-release.md) |

## 工程迁移与发行

| 编号 | 结论 | 理由与限制 | 设计依据 |
|---|---|---|---|
| Q75 | 原仓库新内核与渐进迁移 | 保留可运行链路，减少切换风险 | [工程重构与模块依赖](12-project-refactoring.md) |
| Q76 | 分层模块、单向依赖 | 按需要物理拆分，禁止插件互相依赖实现 | [工程重构与模块依赖](12-project-refactoring.md) |
| Q77 | 公共模型与平台协议纯 Java | 上层服务无需加载 Spark | [工程重构与模块依赖](12-project-refactoring.md) |
| Q78 | JDK 17 构建，保留存量 JDK 11 | 公共层与对应 Spark 线分别验证 | [Spark 双版本兼容设计](05-spark-compatibility.md) |
| Q79 | Maven Wrapper、BOM 和双 Profile | 从干净环境复现构建 | [工程重构与模块依赖](12-project-refactoring.md) |
| Q80 | 采用独立产品版本 5.0.0 | 延续历史编号，构件区分运行环境 | [版本路线图](03-product-roadmap.md) |
| Q81 | SQL、参数和语义优先兼容 | 废弃至少保留两个 Minor，跨 Scala 重编译 | [存量任务迁移指南](14-migration-guide.md) |
| Q82 | 保留 GroupId 和 Extension 类名 | 减小部署改动，内部 Spark 包集中管理 | [工程重构与模块依赖](12-project-refactoring.md) |
| Q83 | 分三批迁移 Connector | 先验证通用路径再扩充专用能力 | [工程重构与模块依赖](12-project-refactoring.md) |
| Q84 | 六层自动化测试 | 按变更频率分配验证成本 | [测试、认证与发行](13-testing-and-release.md) |
| Q85 | Runtime、独立 Connector、Maven SDK | 支持离线部署和分别认证 | [测试、认证与发行](13-testing-and-release.md) |
| Q86 | 中文文档随版本发布 | 参数表自动生成，人工解释语义与限制 | [测试、认证与发行](13-testing-and-release.md) |

## 交付范围与节奏

| 编号 | 结论 | 理由与限制 | 设计依据 |
|---|---|---|---|
| Q87 | 5.0 聚焦新内核与兼容迁移 | 先交付可运行、可扩展、可验收链路 | [版本路线图](03-product-roadmap.md) |
| Q88 | 首版认证候选聚焦核心源和目标 | 以真实读写证明支持范围 | [版本路线图](03-product-roadmap.md) |
| Q89 | 核心双版本同发，插件可分批 | 上游缺口不阻断无关核心能力 | [测试、认证与发行](13-testing-and-release.md) |
| Q90 | M0 至 M6 七个里程碑 | 每一阶段保留可复核证据 | [5.0 研发计划与验收清单](15-development-plan.md) |
| Q91 | 正确性、兼容性和发行物为 GA 门槛 | 避免只验证源码或开发环境 | [测试、认证与发行](13-testing-and-release.md) |
| Q92 | 历史版本维护与迁移窗口 | 新功能集中 5.x，旧版按需修复 | [存量任务迁移指南](14-migration-guide.md) |
| Q93 | 5.1 至 5.5 分主题交付 | 先补可靠性，再扩整库、性能、体验和生态 | [版本路线图](03-product-roadmap.md) |
| Q94 | 里程碑驱动，暂不承诺日期 | 以 M0、M1 实际投入校准 | [5.0 研发计划与验收清单](15-development-plan.md) |
| Q95 | 中文 Markdown 规划和设计交付 | 本轮只写文档，不修改业务代码 | [DataTunnel 5.x 产品规划与技术设计](README.md) |
| Q96 | 运行环境诊断 | doctor | [M6 交付](15-development-plan.md) |
| Q97 | 插件能力清单 | plugins list | [M6 交付](15-development-plan.md) |
| Q98 | 发行版本识别 | version | [M6 交付](15-development-plan.md) |
| Q99 | 分环境配置 | run / validate / explain --profile | [M6 交付](15-development-plan.md) |
| Q100 | 统一错误码与排障指南 | CLI 失败报告 | [M6 交付](15-development-plan.md) |
| Q101 | GitHub Actions 候选发行物构建 | 手动触发候选构建 | [M6 交付](15-development-plan.md) |
