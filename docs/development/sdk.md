# Java SDK

[DataTunnel](../../README.md) › [手册](../README.md) › Java SDK

在源码根目录运行 `./mvnw -pl sdk -am clean install`，将 `com.superior.datatunnel:datatunnel-sdk:5.0.0-SNAPSHOT` 和 POM 安装到本地 Maven 仓库。未发布到公共 Maven 仓库。宿主另需匹配的 core、Spark 和 JDBC 驱动。

```java
var job = com.superior.datatunnel.sdk.JobSql.parse(sql);
var plan = SparkJobs.plan(job);
SparkJobs.bind(spark, Map.of("crm", new SparkJobs.Endpoint("h2", url, new Properties())), 1);
try {
    var inspection = SparkJobs.inspect(spark, job);
    // 宿主核实权限、列差异及目标后，才调用 SparkJobs.submit(spark, job)
} finally {
    SparkJobs.unbind(spark);
}
```

代码片段依赖 java.util、com.superior.datatunnel.core.SparkJobs、已建立的 spark 会话和受信任的 url。使用 JobJson.read 解析等价 JSON。检查计划不等于执行。参见[可编译用例](../../dev/spark/JobChecks.java)。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
