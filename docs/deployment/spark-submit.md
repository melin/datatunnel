# spark-submit 集成

[DataTunnel](../../README.md) › [手册](../README.md) › spark-submit 集成

已有宿主应用时，将扩展及插件提供给 Driver 和 Executor。下例假定宿主已提供匹配的 Spark 发行版，JARS 为审核过且不包含重复 Spark、Scala 或核心类的逗号分隔列表。

```bash

"$SPARK_HOME/bin/spark-submit" --master 'local[2]' --class "$MAIN_CLASS" --jars "$JARS" --conf spark.sql.extensions=com.superior.datatunnel.core.DataTunnelExtensions "$APP_JAR"

```

MAIN_CLASS 和 APP_JAR 由调用方提供，负责创建会话并调用 spark.sql。先运行 SELECT 42 和 HELP，核实两端类来源。该命令是集成模板，不能把 CLI 文件当作应用 JAR。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
