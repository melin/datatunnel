# TASK-OBS-004 同会话隔离及历史风险复验

实现提交 d8ee846feca4da62b5a111a8b0b500c58db9ffe5。FR-OBS-001，TDS-CORE-001、TDS-TEST-001，AC-FR-OBS-001-01、AC-FR-OBS-001-02。

旧入口在 Spark 3.5 / JDK 17 复现三次空数组和 TempTableAlreadyExistsException（tdl_datatunnel_log_1797901692075）。评审发现旧代码遍历会话执行记录且没有把结果追加到数组，投影视图名只精确到毫秒。现按命令分配 UUID，投影解析后在 finally 释放视图。Observation 随原执行采集，不发起二次扫描。等候事件最多两秒，失败或没有读数时保留 UNKNOWN，提交量不从读数推断。该读数描述实际消费的行，不能推断全表大小或每次重试的写入量。

## 执行与结果

基于 092c4a188ba155d97604ff80ef8460ef8dce05b8 和上述提交中的实现补丁，在提交前用 JDK 17 执行两次 `./mvnw -o -ntp -B -gs /tmp/dtc/settings.xml -Pspark-$line -pl assembly -am clean package`，均成功。按 dev/risks/README.md 用相应 Spark jars、assembly/target/runtime 副本、必要的 Kafka 扩展设置 DT_CP 和对应 JAVA_HOME，逐项运行 `bash dev/risks/run.sh 入口名`。EV 摘要为各目录依次按文件名排序拼接「JAR 的小写 SHA256、两个空格、文件名、LF」后取 SHA256。只标识本地运行依赖，不是候选包。数据库和 Kafka 使用仅绑定回环地址的临时容器。

四组合为 Spark 3.5.8 / Scala 2.12 / JDK 11、17 及 Spark 4.1.2 / Scala 2.13 / JDK 17、21。[脱敏执行输出](risk-results.txt) 记录每次退出值、版本与断言。每个入口对应下表两项用例，各次成功均符合预期。

| 入口与 TC | 核对结果 | 通过组合 |
|---|---|---|
| Metrics · TC-OBS-001/002 | 同会话串行、并发各读 3 和 11 行，逐值核对 Log，执行 ID 独立，提交未知。缺列失败保留 FAILED，无输出视图残留 | 4 |
| Overwrite · TC-COMMIT-001/002 | PostgreSQL 16 第二分区失败后旧一万行和依赖保留，三种不安全请求被拒，成功发布两行 | 4 |
| OracleBounds · TC-JDBC-001/002 | Oracle Free 23 的 40000 行实际上下界一致，四分片逐键无重漏，空表与单行各一个分区 | 4 |
| KafkaReplay · TC-KAFKA-001/002 | Kafka 3.9.2 正常停止，重放保留重复，拒绝不支持的保证，异常目标保留 TimeoutException | 仅 3.5 两组 |

Kafka 4.1 未打包，两个 JDK 均未运行，BUG-KAFKA-001 保持 FIXED。未重做 Iceberg、云端及集群验证。新增 Metrics 进入已有 Spark 回归。修复恢复既有指标承诺，未修改用户命令、SQL、插件契约或示例。复核观察点在映射前，视图仅清理本命令创建的对象。未对高负载事件积压进行规模验证。
