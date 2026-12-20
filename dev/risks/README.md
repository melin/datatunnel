# M0.3 隔离回归

使用 JDK 11 或 17、Bash、Python 3、Docker、Spark 3.5.8 / Scala 2.12。DT_CP 使用绝对路径，包含 Spark 运行时、解压后的可信发行包。Kafka 另加同版 spark-sql-kafka-0-10 和 spark-token-provider-kafka-0-10，Iceberg 另加 iceberg-spark-runtime-3.5_2.12 1.10.2。避免加入其他版本的 DataTunnel 类。示例使用本地 Maven 缓存。

```bash
repo="$HOME/.m2/repository/org/apache"
base="$SPARK_HOME/jars/*:$DT_LIB/*"
export DT_CP="$base"
bash dev/risks/run.sh Overwrite
bash dev/risks/run.sh Metrics
bash dev/risks/run.sh OracleBounds
DT_CP="$base:$repo/spark/spark-sql-kafka-0-10_2.12/3.5.8/*:$repo/spark/spark-token-provider-kafka-0-10_2.12/3.5.8/*" bash dev/risks/run.sh KafkaReplay
DT_CP="$base:$repo/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.2/*" bash dev/risks/run.sh IcebergReplay
```

脚本在临时目录运行。数据库及消息服务每次新建、仅绑定本机端口，退出时销毁本次实例和目录。脚本不接受外部目标地址。保留终端输出以便审查。

| 入口 | 判定依据 |
|---|---|
| Overwrite | R01 历史回归。PostgreSQL 16 第二分区违反约束，核对旧数据一万行、依赖视图和约束，拒绝不安全模式，再核对成功发布两行。 |
| Metrics | R04 历史缺陷复现。关联四次作业和 SQL 启动事件，核对 INFO 日志四次空数组，提交量未知。 |
| OracleBounds | R05。Oracle Free 的 40000、0、1 行逐键核对，检查实际哈希范围与分区数。 |
| KafkaReplay | R03 / R02。Kafka 3.9.2 同键 JSON 两值，停流后用第二份缺少提交标记的 checkpoint 重放，检查输出多重集、拒绝未认证保证前后的原目录及不可达目标的异常。 |
| IcebergReplay | R02。对本地 Iceberg 表重复调用同一微批，追加会重复，按键合并只断言选中某个输入值。 |

前两个入口返回成功仅表示复现了现状。修复阶段需切换为正向保护断言，再按对应 TC 验收。
