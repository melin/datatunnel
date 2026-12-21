# DataTunnel

[![FRS](https://github.com/melin/datatunnel/actions/workflows/frs.yml/badge.svg?branch=master)](https://github.com/melin/datatunnel/actions/workflows/frs.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
![Spark](https://img.shields.io/badge/Spark-3.5.8%20%7C%204.1.2-orange)
![Scala](https://img.shields.io/badge/Scala-2.12%20%7C%202.13-red)
![Java](https://img.shields.io/badge/Java-11%20%7C%2017%20%7C%2021-blue)

DataTunnel 基于 Apache Spark 批量搬运和转换数据。可以用一条 SQL 把数据库表写入仓库，也可以用 CLI 或 Java SDK 提交受约束的 JDBC 作业，先检查列映射，再按业务键核对结果。

[从源码构建](https://melin.github.io/datatunnel-website/main/getting-started/build.html) · [本地快速开始](https://melin.github.io/datatunnel-website/main/getting-started/quick-start.html) · [用户手册](https://melin.github.io/datatunnel-website/main/) · [连接器矩阵](https://melin.github.io/datatunnel-website/main/connectors/) · [场景示例](https://melin.github.io/datatunnel-website/main/examples/)

> [!IMPORTANT]
> 本页对应 5.0.0-SNAPSHOT，尚未正式发布。请核对手册标注的源码版本、构件和依赖清单。Kafka 仅维护普通消息链路，不支持 CDC。

## 支持哪些数据源

先按数据源选择 Spark 版本，再确认读写方向。下表中的**读**表示可以用作 `SOURCE`，**写**表示可以用作 `SINK`。点击名称可查看连接参数、示例和使用限制。

| 数据源类型 | 连接器 | Spark 3.5 | Spark 4.1 |
| --- | --- | :---: | :---: |
| 关系型数据库 | [MySQL](https://melin.github.io/datatunnel-website/main/connectors/mysql.html)、[PostgreSQL](https://melin.github.io/datatunnel-website/main/connectors/postgresql.html)、[Oracle](https://melin.github.io/datatunnel-website/main/connectors/oracle.html)、[SQL Server](https://melin.github.io/datatunnel-website/main/connectors/sqlserver.html)、[Db2](https://melin.github.io/datatunnel-website/main/connectors/db2.html) | 读写 | 读写 |
| 国产数据库 | [达梦](https://melin.github.io/datatunnel-website/main/connectors/dameng.html)、[KingbaseES](https://melin.github.io/datatunnel-website/main/connectors/kingbasees.html)、[OceanBase](https://melin.github.io/datatunnel-website/main/connectors/oceanbase.html) | 读写 | 读写 |
| 分析型数据库与数仓 | [Greenplum](https://melin.github.io/datatunnel-website/main/connectors/greenplum.html)、[Gauss / DWS](https://melin.github.io/datatunnel-website/main/connectors/gauss.html)、[HashData](https://melin.github.io/datatunnel-website/main/connectors/hashdata.html)、[SAP HANA](https://melin.github.io/datatunnel-website/main/connectors/hana.html) | 读写 | 读写 |
| Spark 与 Hive | [Spark](https://melin.github.io/datatunnel-website/main/connectors/spark.html)、[Hive](https://melin.github.io/datatunnel-website/main/connectors/hive.html) | 读写 | 读写 |
| 文件与对象存储 | [HDFS](https://melin.github.io/datatunnel-website/main/connectors/hdfs.html)、[Amazon S3](https://melin.github.io/datatunnel-website/main/connectors/s3.html)、[MinIO](https://melin.github.io/datatunnel-website/main/connectors/minio.html)、[阿里云 OSS](https://melin.github.io/datatunnel-website/main/connectors/oss.html)、[腾讯云 COS](https://melin.github.io/datatunnel-website/main/connectors/cos.html) | 读写 | 读写 |
| 调试输出 | [Log](https://melin.github.io/datatunnel-website/main/connectors/log.html) | 仅写 | 仅写 |
| 文件传输 | [FTP](https://melin.github.io/datatunnel-website/main/connectors/ftp.html) | 读写 | — |
| 文档数据库 | [MongoDB](https://melin.github.io/datatunnel-website/main/connectors/mongodb.html) | 读写 | — |
| 云数仓 | [Amazon Redshift](https://melin.github.io/datatunnel-website/main/connectors/redshift.html) | 读写 | — |
| 普通消息 | [Kafka](https://melin.github.io/datatunnel-website/main/connectors/kafka.html) | 读写 | — |
| Kafka 消息写入湖表 | [Delta Lake](https://melin.github.io/datatunnel-website/main/connectors/delta.html)、[Apache Iceberg](https://melin.github.io/datatunnel-website/main/connectors/iceberg.html)、[Apache Paimon](https://melin.github.io/datatunnel-website/main/connectors/paimon.html) | 仅写 | — |

两条运行线共有 **20 个服务**，Spark 3.5 另有 **7 个**。表中的 `—` 表示该运行线的标准包未提供此服务。同一个插件可以提供多个服务，例如 Spark 和 Hive 共用实现。读写方向按服务分别列出，具体的源和目标能否搭配使用，请查看对应页面。

在安装目录运行 `bin/datatunnel plugins list --format table` 查看实际清单。`DISCOVERED` 只表示发现了服务，连接外部系统前还需核对依赖、权限和网络。OSS 的真实读写仍待验证。

遇到 `MISSING_DRIVER` 时，先按[离线依赖指南](https://melin.github.io/datatunnel-website/main/deployment/dependencies.html)安装 [JDBC 驱动](https://melin.github.io/datatunnel-website/main/connectors/jdbc.html)。例如，检查 MySQL 可运行 `bin/datatunnel doctor --connector mysql`。

<details>
<summary>当前两条运行线的标准包均未提供的服务</summary>

以下服务有源码或说明页，但不能直接使用当前标准包运行。具体状态见[连接器矩阵](https://melin.github.io/datatunnel-website/main/connectors/)。

- 分析与数仓：[ClickHouse](https://melin.github.io/datatunnel-website/main/connectors/clickhouse.html)、[Doris](https://melin.github.io/datatunnel-website/main/connectors/doris.html)、[StarRocks](https://melin.github.io/datatunnel-website/main/connectors/starrocks.html)、[MaxCompute](https://melin.github.io/datatunnel-website/main/connectors/maxcompute.html)、[Snowflake](https://melin.github.io/datatunnel-website/main/connectors/snowflake.html)
- NoSQL 与搜索：[Cassandra](https://melin.github.io/datatunnel-website/main/connectors/cassandra.html)、[HBase](https://melin.github.io/datatunnel-website/main/connectors/hbase.html)、[Redis](https://melin.github.io/datatunnel-website/main/connectors/redis.html)、[Elasticsearch](https://melin.github.io/datatunnel-website/main/connectors/elasticsearch.html)、[OpenSearch](https://melin.github.io/datatunnel-website/main/connectors/opensearch.html)
- 协作平台：[飞书](https://melin.github.io/datatunnel-website/main/connectors/feishu.html) 当前存在服务注册异常。

</details>

## 按场景查找示例

| 我想做什么 | 示例 |
| --- | --- |
| 把业务表导入数仓 | [MySQL → Hive](https://melin.github.io/datatunnel-website/main/examples/mysql-to-hive.html) · [Oracle → Hive](https://melin.github.io/datatunnel-website/main/examples/oracle-to-hive.html) |
| 在数据库之间同步订单 | [MySQL → PostgreSQL](https://melin.github.io/datatunnel-website/main/examples/mysql-to-postgresql.html) · [Hive → MySQL](https://melin.github.io/datatunnel-website/main/examples/hive-to-mysql.html) |
| 在数仓与对象存储之间搬运数据 | [Hive → S3](https://melin.github.io/datatunnel-website/main/examples/hive-to-s3.html) · [S3 → Hive](https://melin.github.io/datatunnel-website/main/examples/s3-to-hive.html) · [HDFS → S3](https://melin.github.io/datatunnel-website/main/examples/hdfs-to-s3.html) |
| 了解 Kafka 普通消息的写入限制 | [Kafka → Hive 不支持直接写入的原因与替代步骤](https://melin.github.io/datatunnel-website/main/examples/kafka-to-hive.html) |
| 转换、导出或复制数据 | [金额转换](https://melin.github.io/datatunnel-website/main/examples/data-transform.html) · [导出文件](https://melin.github.io/datatunnel-website/main/examples/file-export.html) · [DistCp 目录复制](https://melin.github.io/datatunnel-website/main/examples/distcp.html) |

## 选择运行环境

| Spark | Scala | 运行 JDK | Maven Profile |
| --- | --- | --- | --- |
| 3.5.8 | 2.12.18 | 11、17 | spark-3.5 |
| 4.1.2 | 2.13.17 | 17、21 | spark-4.1 |

## 跑通第一笔订单

在 Linux 或 macOS 上准备 Bash、匹配的 JDK 和外置 Spark，设置 `JAVA_HOME` 和 `SPARK_HOME`。已有标准包可跳过构建。若从源码构建，请使用 JDK 17，在仓库根目录任选一条命令，完成后进入 `assembly/target`。

| 目标版本 | 构建命令 |
| --- | --- |
| Spark 3.5 | `./mvnw clean package -Pspark-3.5` |
| Spark 4.1 | `./mvnw clean package -Pspark-4.1` |

详见[构建步骤](https://melin.github.io/datatunnel-website/main/getting-started/build.html)和[单独构建插件](https://melin.github.io/datatunnel-website/main/getting-started/build.html#单独构建插件)。

在只含一个标准包的目录执行以下命令。示例使用 Spark 生成一笔订单并写到 Log，无需连接外部数据库。

```bash
test -x "$JAVA_HOME/bin/java"
test -x "$SPARK_HOME/bin/spark-submit"
INSTALL=$(mktemp -d)
tar -xzf datatunnel-*.tar.gz -C "$INSTALL"
export DATATUNNEL_HOME="$(cd "$INSTALL"/datatunnel-* && pwd -P)"
cd "$DATATUNNEL_HOME"
bin/datatunnel doctor
bin/datatunnel sql -f examples/sql/quick-start.sql
```

Log 应输出一行，包含 `id=1` 和 `amount=10.20`。此示例不需要 JDBC 驱动。对应的 SQL 如下。

<!-- GENERATED:examples/sql/quick-start.sql:BEGIN -->
```sql
WITH orders AS (
    SELECT
        1 AS id,
        10.20 AS amount
)
DATATUNNEL
SOURCE('spark') OPTIONS (
    tableName = 'orders',
    columns = ['*']
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/quick-start.sql:END -->

## 继续使用

- [本地快速开始](https://melin.github.io/datatunnel-website/main/getting-started/quick-start.html)包含金额转换和 H2 同步，适合练习列映射和结果核对。
- 运行 `bin/datatunnel sql` 进入[交互终端](https://melin.github.io/datatunnel-website/main/user-guide/cli.html)，或用 `bin/datatunnel sql -f examples/sql/session.sql` 在同一会话执行多条语句。
- 连接业务数据库前，先阅读[连接配置与凭据引用](https://melin.github.io/datatunnel-website/main/user-guide/configuration.html)。部署和集成可参考 [Spark SQL](https://melin.github.io/datatunnel-website/main/deployment/spark-sql.html)、[spark-submit](https://melin.github.io/datatunnel-website/main/deployment/spark-submit.html) 和 [Java SDK](https://melin.github.io/datatunnel-website/main/development/sdk.html)。
