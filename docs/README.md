# DataTunnel 用户手册

[项目首页](../README.md) · 5.0.0-SNAPSHOT · 选择与构件相同的分支或标签。

首次使用从[构建](getting-started/build.md)、[安装](getting-started/installation.md)到[核对第一笔订单](getting-started/quick-start.md)。

## 入门

- [从源码构建](getting-started/build.md)
- [安装并验证](getting-started/installation.md)
- [选择 DataTunnel 入口](getting-started/introduction.md)
- [本地快速开始](getting-started/quick-start.md)

## 作业与运维

- [本地命令行](user-guide/cli.md)
- [作业与会话](user-guide/concepts.md)
- [连接与配置覆盖](user-guide/configuration.md)
- [按文件复制](user-guide/distcp.md)
- [导出查询结果](user-guide/export.md)
- [JobSpec JSON](user-guide/json.md)
- [SQL 使用流程](user-guide/sql.md)
- [同步与恢复](user-guide/synchronization.md)
- [转换与列映射](user-guide/transform.md)
- [故障排查清单](user-guide/troubleshooting.md)

## 部署

[目录](deployment/README.md)

- [部署配置核对](deployment/configuration.md)
- [并排升级与回退](deployment/upgrade.md)
- [安装与发现插件](deployment/connector-installation.md)
- [离线依赖准备](deployment/dependencies.md)
- [Kubernetes 部署参考](deployment/kubernetes.md)
- [本地模式](deployment/local.md)
- [Spark SQL 会话](deployment/spark-sql.md)
- [spark-submit 集成](deployment/spark-submit.md)
- [Spark Standalone 提交](deployment/standalone.md)
- [YARN 部署参考](deployment/yarn.md)

## SQL

[目录](sql/README.md)

- [列映射](sql/column-mapping.md)
- [Connector SQL](sql/connector-sql.md)
- [WITH 公共表表达式](sql/cte.md)
- [DISTCP 复制](sql/distcp.md)
- [EXPLAIN 解释](sql/explain.md)
- [EXPORT TABLE 导出](sql/export.md)
- [HELP 查询](sql/help.md)
- [Job SQL](sql/job-sql.md)
- [OPTIONS 参数](sql/options.md)
- [参数与绑定](sql/parameters.md)
- [SINK 写入](sql/sink.md)
- [SOURCE 读取](sql/source.md)
- [原生 Spark SQL](sql/spark-sql.md)
- [TRANSFORM 转换](sql/transform.md)
- [VALIDATE 校验](sql/validate.md)

## 连接器

[按服务和 Spark 版本查找全部连接器](connectors/README.md) · [JDBC 公共规则](connectors/jdbc.md)

## 场景

[目录](examples/README.md)

- [金额转分](examples/data-transform.md)
- [HDFS 文件复制到 S3](examples/distcp.md)
- [文件导出](examples/file-export.md)
- [HDFS → S3](examples/hdfs-to-s3.md)
- [Hive → MySQL](examples/hive-to-mysql.md)
- [Hive → S3](examples/hive-to-s3.md)
- [Kafka → Hive 的边界](examples/kafka-to-hive.md)
- [多表筛选与核对](examples/multi-table-sync.md)
- [MySQL → Hive](examples/mysql-to-hive.md)
- [MySQL → PostgreSQL](examples/mysql-to-postgresql.md)
- [Oracle → Hive](examples/oracle-to-hive.md)
- [S3 → Hive](examples/s3-to-hive.md)

## 参考

- [版本与兼容性](reference/compatibility.md)
- [依赖与许可](reference/dependencies.md)
- [错误码与退出状态](reference/error-codes.md)
- [命令速查](reference/sql-reference.md)

## 开发

- [执行架构](development/architecture.md)
- [插件开发](development/connector-development.md)
- [Java SDK](development/sdk.md)
- [验证与贡献](development/testing.md)
