# DataTunnel

[![FRS](https://github.com/melin/datatunnel/actions/workflows/frs.yml/badge.svg?branch=master)](https://github.com/melin/datatunnel/actions/workflows/frs.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
![Spark](https://img.shields.io/badge/Spark-3.5.8%20%7C%204.1.2-orange)
![Scala](https://img.shields.io/badge/Scala-2.12%20%7C%202.13-red)
![Java](https://img.shields.io/badge/Java-11%20%7C%2017%20%7C%2021-blue)

DataTunnel 基于 Apache Spark 批量搬运和转换数据。可以用一条 SQL 把数据库表写入仓库，也可以用 CLI 或 Java SDK 提交受约束的 JDBC 作业，先检查列映射，再按业务键核对结果。

[从源码构建](docs/getting-started/build.md) · [本地快速开始](docs/getting-started/quick-start.md) · [用户手册](docs/README.md) · [连接器矩阵](docs/connectors/README.md) · [场景示例](docs/examples/README.md)

> [!IMPORTANT]
> 本页跟随当前分支。5.0.0-SNAPSHOT 是开发版本，未正式发布。请用同一提交的文档、构件和依赖清单。Kafka 仅维护普通消息链路，不支持 CDC。

## 选择运行环境

| Spark | Scala | 运行 JDK | Maven Profile |
| --- | --- | --- | --- |
| 3.5.8 | 2.12.18 | 11、17 | spark-3.5 |
| 4.1.2 | 2.13.17 | 17、21 | spark-4.1 |

两条线均用 JDK 17 构建。插件集合不同，不能跨线混用。准备好 Git、Python 3.11 和 JAVA_HOME，在仓库根目录运行下列命令。首次构建需要下载 Maven Wrapper 与依赖。

```bash
export OUT="$(mktemp -d)" CACHE="$(mktemp -d)"
bash dev/release/build.sh 3.5 "$OUT/3.5" "$CACHE/3.5"
bash dev/docs/run.sh "$OUT/3.5/bundle"
```

## 第一条同步语句

上面的脚本会执行这条自包含的 [SQL](examples/sql/quick-start.sql)，核对 Log 中的 `id=1`、`amount=10.20`。无需外部数据库。

<!-- GENERATED:examples/sql/quick-start.sql:BEGIN -->
```sql
WITH orders AS (SELECT 1 AS id, 10.20 AS amount)
DATATUNNEL SOURCE('spark') OPTIONS(tableName='orders',columns=['*'])
SINK('log') OPTIONS(numRows=10)
```
<!-- GENERATED:examples/sql/quick-start.sql:END -->

## 使用路径

```mermaid
flowchart LR
  CLI[CLI / SDK] --> Job[Job SQL / JSON]
  Job --> Plan[绑定与预检] --> JDBC[JDBC 全量追加]
  SQL[Spark SQL 扩展] --> Source[Source] --> Transform[可选 SQL 转换] --> Sink[Sink]
  SQL --> Files[EXPORT / DISTCP]
  SQL --> Job
```

- 需要预检、退出码和机器可读报告时，从 [CLI](docs/user-guide/cli.md) 开始。
- 需要 CTE、字段映射和多种读写插件时，使用 [Connector SQL](docs/sql/connector-sql.md)。
- 需要复制文件时，先区分 [DistCp](docs/user-guide/distcp.md) 与 [查询结果导出](docs/user-guide/export.md)。

| 数据类型 | 入口 | 注意事项 |
| --- | --- | --- |
| 关系数据库 | [MySQL](docs/connectors/mysql.md)、[Oracle](docs/connectors/oracle.md)、[PostgreSQL](docs/connectors/postgresql.md) | 核实驱动、并发和目标模式 |
| 表与文件 | [Hive](docs/connectors/hive.md)、[HDFS](docs/connectors/hdfs.md)、[S3](docs/connectors/s3.md) | 先用新表或新前缀验证 |
| 普通消息与湖表 | [Kafka](docs/connectors/kafka.md)、[Iceberg](docs/connectors/iceberg.md)、[Paimon](docs/connectors/paimon.md) | 区分 Kafka 目标与独立批处理 |

### [MySQL → Hive](docs/examples/mysql-to-hive.md)

<!-- GENERATED:examples/sql/mysql-to-hive.sql:BEGIN -->
```sql
DATATUNNEL SOURCE('mysql') OPTIONS(jdbcUrl='${DT_JDBC_URL}',username='${DT_USER}',password='${DT_PASSWORD}',databaseName='demo',tableName='orders',columns=['id','amount'])
SINK('hive') OPTIONS(databaseName='demo',tableName='orders_stage',writeMode='APPEND')
```
<!-- GENERATED:examples/sql/mysql-to-hive.sql:END -->

### [HDFS → S3](docs/examples/hdfs-to-s3.md)

<!-- GENERATED:examples/sql/hdfs-to-s3.sql:BEGIN -->
```sql
DATATUNNEL SOURCE('hdfs') OPTIONS(format='PARQUET',paths=['hdfs:///demo/orders/'])
SINK('s3') OPTIONS(endpoint='${DT_ENDPOINT}',region='${DT_REGION}',accessKey='${DT_ACCESS_KEY}',secretKey='${DT_SECRET_KEY}',sslEnabled=true,format='PARQUET',path='s3a://demo-bucket/demo/new-run/',compression='ZSTD',writeMode='APPEND')
```
<!-- GENERATED:examples/sql/hdfs-to-s3.sql:END -->

以上两条是需要替换端点和凭据引用的配置示例。解析通过不能证明已连接外部服务。

## 参与开发

阅读[架构与扩展](docs/development/architecture.md)、[测试方法](docs/development/testing.md)和[贡献约定](AGENTS.md)。项目自有代码按 [Apache License 2.0](LICENSE) 授权，第三方组件见[依赖说明](docs/reference/dependencies.md)。
