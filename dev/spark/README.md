# Spark 核心矩阵

使用同一 Git 提交的两个独立工作目录。每条线分别指定独立的 Maven 仓库、空的输出目录和 JDK 17，使用 Python 3.11。以 3.5 为例，另一份检出将 line 设为 4.1。

```bash
line=3.5
./mvnw -B "-Dmaven.repo.local=$PWD/.m2-$line" "-Pspark-$line" -pl assembly -am clean verify
python3.11 dev/spark/pack.py "bundle-$line" --freeze "$line"
cp=$(python3.11 dev/spark/pack.py "bundle-$line")
"$JAVA_HOME/bin/java" dev/spark/CheckClasspath.java "$line" "$cp"
```

每条线构建一次。保留 bundle 中的 SHA-256 清单、程序集 JAR 和 DistCp 测试使用的 Spark 依赖，后者包含用于 Catalog 隔离的 H2。测试包仅供回放，不作为部署包。4.1 选择 Hive、Log、JDBC 和 DistCp，其余插件及 examples 未纳入。3.5 保持原程序集范围。

| Spark | Scala | 启动 JDK |
|---|---|---|
| 3.5.8 | 2.12.18 | 11、17 |
| 4.1.2 | 2.13.17 | 17、21 |

每次设置 JAVA_HOME 指向对应的运行 JDK，执行 `bash dev/spark/verify.sh "$line" "bundle-$line" "$RESULTS"`。同一轮四个进程共享新建的空结果目录，或将四个 JSON 汇集到同一空目录。全部返回成功后运行 `python3.11 dev/spark/matrix.py "$RESULTS"`。缺少组合、版本不符或同线清单不同均失败。用 `python3.11 -B -m unittest discover dev/spark` 重放负例。

测试加载真实扩展，检查历史 SQL 的输出行、HELP 字段、跨 Catalog 导出、异常分类、并发和重试统计，以及临时目录 DistCp 键集。ExecutionChecks 主动触发一次失败，日志中的 first attempt 属于预期。driver 和 executor 在 local 模式加载同一 JAR，此检查不覆盖跨主机分发、生产 Hadoop 环境、外部数据库写入或所有连接器的认证。

## GitHub Actions

[工作流](../../.github/workflows/spark.yml) 在 PR、master 推送及手动触发时启动。两个构建任务各自下载依赖，构建日志和测试 XML 保留 7 天，运行包保留 1 天。四个运行任务分别下载匹配的包。汇总任务 `matrix-check` 同时检查上游状态和四份结果。分支保护由仓库管理员配置。

本地可在独立检出中用 `bash dev/spark/build.sh 3.5 "$OUT" "$REPO"` 执行同一构建，OUT 和 REPO 分别指向新的输出目录和本线 Maven 仓库。换到另一份检出运行 4.1。先串行再并行，各次使用新输出目录。检查两份 build 日志、manifest 和 Surefire XML。重放构建失败可在独立检出运行以下命令。

```bash
if bash dev/spark/build.sh 3.5 "$OUT/conflict" "$REPO" -Pspark-4.1; then
  exit 1
fi
grep -F "Conflicting profiles" "$OUT/conflict/build-3.5.log"
```

## M3 JDBC 预检与参数

在同一 SparkSession 注册 `DataTunnelExtensions`，用 `SparkJobs.bind(session, provider, resolver, limit)` 配置受信连接和允许访问的参数。以下示例要求 provider 提供 H2 逻辑连接 crm，resolver 为 param.start 与 conf.stop 分别提供整数 4 和 9。完整示例见 [BindingChecks.java](BindingChecks.java)。

```sql
VALIDATE DATATUNNEL OPTIONS(jobId='orders')
SOURCE('h2') OPTIONS(datasource='crm', tableName='orders', columns=['id','amount'],
  windowColumn='id', windowStart='${param.start}', windowEnd='${conf.stop}')
SINK('h2') OPTIONS(datasource='crm', tableName='orders_stage', columns=['id','amount']);
```

将 VALIDATE 改成 EXPLAIN 可查看相同的只读 JSON。两者均先检查单目标 FULL / APPEND 计划和 JDBC 驱动，再通过 JDBC 元数据比较声明列。缺失或不可见的列会标记为 missing or unknown。权限始终为 UNKNOWN。只读检查不保证实际写入一定成功。移除命令前缀会真实执行追加。

窗口是左闭右开区间，两个边界需同类型，支持 Integer、Long、BigDecimal、LocalDate、Instant。resolver 接收命名空间与键名，调用方显式提供 param、conf、env 的允许值。连接 Properties 可使用完整的 secret 或 env 引用。不要把明文凭据放进 SQL、URL 或作业定义。每次预检或执行只解析一次同名引用，无跨域回退。运行 ID 仅在执行阶段生成，不能用作离线窗口边界。

## M4 JDBC 读取

默认 Endpoint 保持单分区并禁用自定义查询。调用方通过 `new SparkJobs.Endpoint(type, url, properties, readLimit, allowQuery)` 指定单次读取的分区上限，并仅对可信 SQL 和只读连接启用查询。SQL 文本由数据库执行，起始关键字检查不能代替数据库权限控制。

- 表读取可同时设置 `partitionColumn`、`lowerBound`、`upperBound` 和 `parallelism`。上下界用作 Spark 步长计算，业务范围另由 windowColumn 与左右边界指定。写入保留单分区。参阅 [RangeChecks](RangeChecks.java)。
- `query` 与 tableName 互斥，只接受单条 SELECT，不组合范围分片。预检不执行用户查询，无法由表元数据确定的字段报告未知。
- 独立的 `DriverBundle.distribute` 和 `withConnection` 用于按任务分发私有 JDBC 驱动。方言通过 `JdbcDialectProvider` 发现。参阅 [DriverChecks](DriverChecks.java) 和 [双进程脚本](drivers.sh)。已有 Spark 内置 JDBC 读写继续使用共享驱动。
