# 独立湖表批处理

`LakeCatalog.PAIMON` 和 `LakeCatalog.ICEBERG` 只提供限定表名的批读和追加。运行时由宿主单独装配，使用原始 jar 名。启动 Spark 前为 Paimon 配置 `spark.sql.extensions=org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions`。在独立会话执行 `configure(spark, name, warehouse)`，由调用方预建表，再调用 `append(data, "catalog.db.table")` 和 `read(spark, "catalog.db.table")`。运行时检查覆盖 Catalog 类唯一性、Spark/Scala 版本标识和 JVM 类加载，不验证重命名 jar 的真实性。

## 重放

按 [批处理测试](../../dev/spark/batch.md) 启动隔离数据库。指定对应的 LINE、JAVA_HOME、BUNDLE 以及 MYSQL_PORT、PG_PORT，以下命令使用本地 Maven 仓库中的官方运行时。两个正向用例使用不同 JVM，移除 DataTunnel Kafka 插件。负向用例传入另一条 Spark 线的 Iceberg 包，同时不提供 Paimon。

```bash
line=$LINE
folder=$BUNDLE
repo=$HOME/.m2/repository/org/apache
if [ "$line" = 3.5 ]; then
  ver=1.10.2
  v=3.5_2.12
  other=4.1_2.13
else
  ver=1.11.0
  v=4.1_2.13
  other=3.5_2.12
fi
ice=$repo/iceberg/iceberg-spark-runtime
pm=$repo/paimon/paimon-spark
bash dev/spark/lake.sh "$folder" "$MYSQL_PORT" "$PG_PORT" "$pm-$v/2.1.0/paimon-spark-$v-2.1.0.jar" "$ice-$v/$ver/iceberg-spark-runtime-$v-$ver.jar" "$ice-$other/1.11.0/iceberg-spark-runtime-$other-1.11.0.jar"
```

Spark 3.5 使用 Iceberg 1.10.2。1.11.0 的 SparkCatalog 类需要 Java 17，不能用于 Java 11。Spark 4.1 使用 Iceberg 1.11.0。Paimon 两线均为 2.1.0。测试使用本地文件仓库，不覆盖共享元数据服务、流式作业、更新或覆盖。
