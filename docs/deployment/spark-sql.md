# Spark SQL 会话

[DataTunnel](../../README.md) › [手册](../README.md) › Spark SQL 会话

准备与[提交模板](spark-submit.md)相同的宿主环境。

```bash

"$SPARK_HOME/bin/spark-sql" --jars "$JARS" --conf spark.sql.extensions=com.superior.datatunnel.core.DataTunnelExtensions

```

在交互终端执行 `SELECT 42;` 和 `DATATUNNEL HELP SOURCE('hive');`。前者应返回 42，后者返回参数行。会话创建后再修改扩展配置可能无效。Job SQL 的连接需宿主显式绑定。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
