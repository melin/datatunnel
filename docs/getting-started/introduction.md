# 选择 DataTunnel 入口

[DataTunnel](../../README.md) › [手册](../README.md) › 选择 DataTunnel 入口

要在 Spark 会话中读取插件数据、执行 SQL 转换或写文件，选择 [Connector SQL](../sql/connector-sql.md)。只需定时把一张 JDBC 表追加到另一张表，可以选择 [Job SQL](../sql/job-sql.md) 或等价 JSON，交给[本地 CLI](../user-guide/cli.md)。已有 Spark 应用可使用 [spark-submit](../deployment/spark-submit.md) 提交，嵌入 Java 程序时使用 [SDK](../development/sdk.md)。

先确定 Spark 线，再查[连接器矩阵](../connectors/README.md)的方向和驱动。用一行数据验证类型与权限，再决定并发、提交和恢复策略。若目标是复制原始文件，直接使用 DistCp。普通消息有独立路径，不提供 CDC。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
