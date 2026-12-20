# M2 基础作业

`datatunnel-sdk` 独立编译为 Java 11，依赖 Jackson。使用 `./mvnw -pl sdk clean verify` 验证纯模型。`JobSql.parse`、`JobJson.read` 与 `DataTunnelJobSpec.builder()` 接受[三个基础示例](../docs/planning/07-sql-dsl.md#50-基础任务)。`JobJson.write` 序列化未绑定作业，数组保序，未知主版本拒绝。敏感参数使用引用，实际 JDBC 连接信息由宿主提供，禁止放入作业文本。

## 运行

在已启用 DataTunnel 扩展的会话上，通过 core 模块的 `SparkJobs` 绑定可信连接。下例各变量由调用方提供。三种提交方式任选一次，APPEND 重复提交会产生额外写入。

```java
SparkJobs.bind(spark, Map.of(
    "crm", new SparkJobs.Endpoint("mysql", mysqlUrl, readProperties),
    "warehouse", new SparkJobs.Endpoint("postgresql", postgresUrl, writeProperties)
), 2);
try {
    ExecutionPlan plan = SparkJobs.plan(spec);
    RunReport report = SparkJobs.submit(spark, spec);
    // JSON 入口使用 SparkJobs.submitJson(spark, json)
    // SQL 入口使用 RunReport.fromJson(spark.sql(sql).first().getString(0))
} finally {
    SparkJobs.unbind(spark);
}
```

绑定限当前 SparkSession，最后一个参数限制同时运行的任务数。每次传输使用独立子会话和作业组。`SparkRun` 提供显式取消和新尝试，调用方先确认上次副作用，避免重复追加。`RunReport.committedRows` 为 null 表示提交量未知，读取量通过 Spark Observation 获得。

## 边界

- 新 SQL 从 `DATATUNNEL OPTIONS (...)` 开始。仅支持基础单源、单目标 JDBC 全量追加。使用简单表名、按相同顺序列出的显式列、逻辑数据源名称和非负整数重试参数。执行器限定零自动重试，读取和写入均上限 1。目标允许正整数 `batchSize`。实际作业使用 Spark JDBC 读写，目标表应事先配置好字段和约束。
- 执行前检查类型与能力，不接受请求幂等、覆盖写入、重试或未实现的选项。普通 SQL 和旧版 DataTunnel 语句仍走原入口。基础模型可描述多个目标，当前 JDBC 执行器仅接受一个。
- [JobChecks](../dev/spark/JobChecks.java) 在 `verify.sh` 中使用隔离 H2。设置 JAVA_HOME 后执行 `bash dev/spark/check-orders.sh BUNDLE` 验证 MySQL 8.0 到 PostgreSQL 16。需要 Docker 和隔离测试机，临时空口令或 trust 数据库仅绑定回环端口。不要将测试脚本指向现有数据库。
