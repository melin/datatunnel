# D2 用户发行与使用决策

以下为五轮已采纳的产品决定。编号按原讨论顺序固定，正式规格与实施状态见[计划](distribution-plan.md)。

| 来源 | 决定 |
| --- | --- |
| D2R1Q01 | 用户源码构建、安装、使用、诊断全过程无直接或间接 Python 依赖 |
| D2R1Q02 | 内部 FRS、钩子、CI、文档生成与发布审计可用 Python 3.11 |
| D2R1Q03 | 推荐 ./mvnw clean package -Pspark-3.5 或 -Pspark-4.1 |
| D2R1Q04 | tar.gz 解压即用，外置 Spark 与受许可限制依赖，无 install.py |
| D2R1Q05 | 薄 Shell 启动 Java CLI，保留 version、doctor、plugins list、validate、explain、run |
| D2R1Q06 | 文档优先级为 Spark SQL、CLI、spark-submit、SDK |
| D2R1Q07 | Linux/macOS 仅要求 JDK、Spark、Bash、Wrapper，无需预装 Maven、Scala、Node、Docker、jq 或 Python |
| D2R1Q08 | 用户路径与开发规划分离，不要求执行研发治理及文档测试 |
| D2R1Q09 | 独立无 Python 门禁覆盖双线构建、CLI、插件、SQL、H2，失败阻止合并 |
| D2R1Q10 | 需求正式登记，早期代号 D1.1 由 D2 取代 |
| D2R2Q01 | 标准 Maven package 直接生成运行包，无额外打包脚本 |
| D2R2Q02 | 默认 spark-3.5 |
| D2R2Q03 | 支持合规系统 Maven，Enforcer 拒绝错误工具版本 |
| D2R2Q04 | package -DskipTests 可用，verify 全量，install 支持 SDK，不依赖 Surefire 报告 |
| D2R2Q05 | 复用 assembly，新增独立 Java cli 模块 |
| D2R2Q06 | datatunnel-5.0.0-SNAPSHOT-spark-3.5_2.12.tar.gz 和 4.1_2.13 同构命名，清单写补丁版本 |
| D2R2Q07 | 外置 SPARK_HOME、Spark、Scala、Hadoop 与 JDK，识别 JAVA_HOME、DATATUNNEL_HOME 和 PATH |
| D2R2Q08 | 每线一个标准包，另有插件和 SDK JAR/POM，不分 full/lite，无 Docker 前置 |
| D2R2Q09 | 包含 bin/datatunnel、环境模板、conf、lib、connectors、drivers、examples、LICENSE、NOTICE、README、release.json、SHA256SUMS，支持只读安装和外部日志临时目录 |
| D2R2Q10 | 按物理模块隔离私有 lib，别名共享 |
| D2R2Q11 | 基础 JDBC、Hive/Spark、Log、HDFS、S3，Kafka、FTP、MongoDB、Redshift、湖仓、OLAP 等可选，按实测保留历史覆盖 |
| D2R2Q12 | -pl connectors/kafka -am 独立 ZIP，带许可允许的私有依赖、描述、版本、校验值，排除 Core/Spark/Scala |
| D2R2Q13 | 外置驱动缺失或重复给出诊断，禁止自动下载 |
| D2R2Q14 | SPI 发现，保留默认 JSON，显式人读格式，发现不等于 AVAILABLE |
| D2R2Q15 | Java 11 独立 CLI，复用 SDK 和 BatchCli |
| D2R2Q16 | 使用 Picocli |
| D2R2Q17 | Shell 到 Java 再到 Spark 子进程，保护标准输入、凭据和报告 |
| D2R2Q18 | version、doctor、help、plugins list 不启动 SparkSession |
| D2R2Q19 | 保持 --sql-file/--config、--bindings、--profile、--param、JSON、退出码 0/2/3/4/5、inputDigest 的 Python json.dumps(sort_keys=True) 转义与空格，未知提交不重试 |
| D2R2Q20 | 解压后 doctor 与 sql -f examples/sql/quick-start.sql 验证 id=1、金额 10.20 |
| D2R2Q21 | sql -f/-e 覆盖原生、Connector、DistCp、Export，run 独立接受 JobSQL/JSON |
| D2R2Q22 | 示例顺序为 SQL→Log、转换、H2→H2、MySQL→Hive、Hive→S3 |
| D2R2Q23 | 用户包排除测试库和研发脚本，内部验证包独立 |
| D2R3Q01 | sql 支持文件、表达式及交互 |
| D2R3Q02 | 同会话多语句，正确识别引号与注释内分号，首错停止，无全局回滚 |
| D2R3Q03 | 原生 SQL 委托 Spark |
| D2R3Q04 | 参数、配置和环境变量分命名空间，缺失拒绝，敏感值仅走绑定 |
| D2R3Q05 | table/json/csv/vertical、默认展示 100 行与截断 50 字符，--quiet 仅影响显示 |
| D2R3Q06 | 使用官方 spark-submit |
| D2R3Q07 | local 优先，Standalone、YARN client P1，Kubernetes 参考 P2 |
| D2R3Q08 | 支持 master、deploy-mode、queue、name、driver-memory、executor-memory、executor-cores、num-executors、conf、jars、files，保护入口类 |
| D2R3Q09 | 默认 local[2] |
| D2R3Q10 | 支持直接 spark-submit、CLI、SDK 入口 |
| D2R3Q11 | 独立插件加载与旧适配桥接，覆盖 Driver 和 Executor |
| D2R3Q12 | Java/Spark/Scala/Hadoop/API/SDK/日志父优先，私有依赖子优先，JDBC 驱动独立 |
| D2R3Q13 | 生成 connector.json 并比对 SPI |
| D2R3Q14 | 离线 plugins list/info/install/verify/remove，安全解压、失败回退、不热替换 |
| D2R3Q15 | 按需加载插件 |
| D2R3Q16 | datatunnel-defaults.conf 使用 Java Properties，另有 env.sh、log4j2.properties、connections.json、dev/test/prod.json |
| D2R3Q17 | CLI 优先于指定属性文件、默认文件和内置值，--param 优先于 profile 与公共值，端点整体替换，同层重复拒绝 |
| D2R3Q18 | --conf-dir 优先于 DATATUNNEL_CONF_DIR 和 conf，只读安装、日志和临时目录分离 |
| D2R3Q19 | ${env.} 引用凭据，日志、UI、计划、argv 和 Executor 不泄露明文 |
| D2R3Q20 | stdout 仅结果或 JSON，进度与日志走 stderr |
| D2R3Q21 | doctor --verbose --format json/table --connector 不连库，指定驱动缺失失败，其余可选项告警 |
| D2R3Q22 | 保留 DT-ARG、DEP、RUN、COMMIT-UNKNOWN、UNKNOWN 分类并补充排查指引 |
| D2R3Q23 | distribution.yml 隔离验证无 Python |
| D2R3Q24 | JDK 17 每线构建一次，3.5.8/2.12.18 跑 JDK 11/17，4.1.2/2.13.17 跑 17/21 |
| D2R3Q25 | 全新环境回放文档，无源码研发工具和 Maven 缓存 |
| D2R3Q26 | merge-gate 验证发行证据，缺失、跳过、取消、失败均阻断，README 命令变更触发全量 |
| D2R4Q01 | 统一里程碑 D2，替代 D1.1 展示名 |
| D2R4Q02 | 同线补丁经检查允许，未认证组合警告 |
| D2R4Q03 | 默认 compatible，生产推荐 strict 精确版本；运行线、Scala 二进制、JDK、API、重复或变更的核心 ABI 不符拒绝 |
| D2R4Q04 | 继承 HADOOP_CONF_DIR 与 YARN_CONF_DIR，Apache、CDH/CDP、EMR 不笼统承诺 |
| D2R4Q05 | 官方组件锁定 SHA，用户驱动记录来源、版本、冲突并可选锁定 |
| D2R4Q06 | JLine 3 历史与补全，非交互无横幅 |
| D2R4Q07 | 多行和 HELP、EXIT、QUIT、CLEAR、HISTORY、SOURCE file.sql、SHOW CONNECTORS 仅限终端元命令 |
| D2R4Q08 | 首期补全关键字、名称、连接器参数，后续元数据补全须超时与缓存 |
| D2R4Q09 | 默认内存历史，显式启用 ~/.datatunnel/history，最多 1000 条，过滤敏感输入 |
| D2R4Q10 | Ctrl+C 清空或取消 JobGroup，不回滚，Ctrl+D 退出 |
| D2R4Q11 | 插件独立版本与兼容范围 |
| D2R4Q12 | 多版本共存，active.json 单活，plugins activate/rollback/versions，运行任务固化快照 |
| D2R4Q13 | 离线暂存、校验、加锁、原子切换，失败保留旧版本 |
| D2R4Q14 | 兼容 Bee 与 ConnectorProvider SPI |
| D2R4Q15 | DATATUNNEL_CONNECTORS_DIR、DATATUNNEL_DRIVERS_DIR 和属性配置，重复拒绝 |
| D2R4Q16 | 区分 Client 和 Cluster，提交成功不代表执行成功 |
| D2R4Q17 | 资源清单配合 --jars、--files，双端核验 |
| D2R4Q18 | status/cancel --application-id 仅开放可靠后端 |
| D2R4Q19 | 不建设 Server、数据库或调度器 |
| D2R4Q20 | Python CLI 仅保留旧协议测试夹具 |
| D2R4Q21 | 新旧差分用独立数据库，仅屏蔽易变标识 |
| D2R4Q22 | 并排安装，切换 current，核对提交和数据后回退 |
| D2R4Q23 | D2.1 构建、.2 CLI、.3 Spark、.4 插件、.5 SQL、.6 配置、.7 集群、.8 门禁、.9 文档 |
| D2R4Q24 | A 完成 .1/.2/.3 与部分 .6/.8/.9，B 完成 .4/.5/.6，C 收尾 .7/.8/.9 |
| D2R4Q25 | 保持历史 SQL、JDBC、覆盖、提交重试、Kafka 普通消息、SDK 语义，不增加 CDC |
| D2R5Q01 | 构建命令指明 assembly/target/ 与 SHA 核验 |
| D2R5Q02 | Central 优先，厂商仓库限定范围，支持 Nexus/Artifactory settings，固定版本 |
| D2R5Q03 | 预热 Wrapper 与依赖后同镜像 -o 离线，不引入动态依赖 |
| D2R5Q04 | 同树 3.5→4.1→3.5 清洁切换检查残留，CI 另有隔离构建 |
| D2R5Q05 | Java 11 CLI 编译不依赖 Spark、Scala 或 Core，用 SDK 与进程边界 |
| D2R5Q06 | Picocli、JLine 3、Jackson、SLF4J、Log4j2、Properties、NIO、ProcessBuilder、MessageDigest、ZIP，不引入 Spring/Guice |
| D2R5Q07 | Core 内 SqlApplication、JobApplication、PluginApplication、SparkSessionFactory、SqlScriptExecutor、ExecutionReporter 复用 BatchCli |
| D2R5Q08 | L1 按需目录，L2 实际冲突独立加载，L3 需独立进程的危险组合直接阻断 |
| D2R5Q09 | CLI 私有依赖 ≤15 MB、标准包 ≤150 MB 初期超限告警，禁止重复 Core 或夹带 Spark、Scala、Python |
| D2R5Q10 | 固定环境冷暖 P95 参考 help 500ms、version 1s、plugins list 2s、doctor 3s、sql SELECT 1 15s，待基线 |
| D2R5Q11 | 冷构建、缓存、跳测、模块、离线和切换分别建基线，排除网络后回退超过 20% 告警 |
| D2R5Q12 | README 仅首次使用 |
| D2R5Q13 | 备好 JDK、Spark 和压缩包后五分钟跑通，下载耗时单列 |
| D2R5Q14 | 38 页各含简介、版本、方向、安装、依赖、驱动、Source、Sink、类型、示例、性能、安全、FAQ、验证 |
| D2R5Q15 | 复用 FRS 领域，保留历史记录 |
| D2R5Q16 | distribution-decisions.md 逐条追溯 |
| D2R5Q17 | A01～18 为 P0，A19/20/22 为 P1，A21 为 P2 |
| D2R5Q18 | 三个顺序 PR，均基于上一阶段合并且全绿的最新 master |
| D2R5Q19 | 各阶段本地验证、评审、推送草稿 PR，Spark、候选包与发行证据完整，合并单独授权 |
| D2R5Q20 | A 优先交付 Java CLI、外置 Spark、JDBC H2 和无 Python 文档，B 扩展 SQL 和插件，C 集群 |
