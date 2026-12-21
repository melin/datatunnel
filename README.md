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

## 跑通第一笔订单

准备 Linux 或 macOS、Bash、匹配的 JDK、外置 Spark 和一份 DataTunnel 标准包。设置 JAVA_HOME 和 SPARK_HOME。若从源码开始，在仓库根使用 JDK 17 执行 `./mvnw clean package -Pspark-3.5` 或 `./mvnw clean package -Pspark-4.1`，然后进入 `assembly/target`。详见[构建步骤](docs/getting-started/build.md)。需要单独打包连接器时，参阅[插件 ZIP 构建示例](docs/getting-started/build.md#单独构建插件)。

在只含一个标准包和对应摘要的目录执行。下载时间单列，准备好上述文件后可在五分钟内核对第一行输出。

```bash
test -x "$JAVA_HOME/bin/java"
test -x "$SPARK_HOME/bin/spark-submit"
check_sha256() {
  if command -v sha256sum >/dev/null; then sha256sum -c "$1"; else shasum -a 256 -c "$1"; fi
}
check_sha256 datatunnel-*.tar.gz.sha256
INSTALL=$(mktemp -d)
tar -xzf datatunnel-*.tar.gz -C "$INSTALL"
export DATATUNNEL_HOME="$(cd "$INSTALL"/datatunnel-* && pwd -P)"
cd "$DATATUNNEL_HOME"
check_sha256 SHA256SUMS
bin/datatunnel doctor
bin/datatunnel sql -f examples/sql/quick-start.sql
```

核对 Log 输出中的 `id=1` 和 `amount=10.20`。这个示例从 Spark 生成一行数据，无需数据库。doctor 提示未安装可选 JDBC 驱动时仍可运行。

<!-- GENERATED:examples/sql/quick-start.sql:BEGIN -->
```sql
WITH orders AS (SELECT 1 AS id, 10.20 AS amount)
DATATUNNEL SOURCE('spark') OPTIONS(tableName='orders',columns=['*'])
SINK('log') OPTIONS(numRows=10)
```
<!-- GENERATED:examples/sql/quick-start.sql:END -->

接下来可按[本地快速开始](docs/getting-started/quick-start.md)执行金额转换和 H2 同步。在终端运行 `bin/datatunnel sql` 进入交互会话，或用 `bin/datatunnel sql -f examples/sql/session.sql` 运行同会话脚本。配置覆盖与凭据引用见[配置指南](docs/user-guide/configuration.md)。更多入口见 [Spark SQL](docs/deployment/spark-sql.md)、[CLI](docs/user-guide/cli.md)、[spark-submit](docs/deployment/spark-submit.md) 和 [Java SDK](docs/development/sdk.md)。
