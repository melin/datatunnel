# M5 批处理连接器本地验证

在 [M4 草稿 PR 的 9 项检查通过](../M4/remote.md) 后开始。15 项任务中 12 项完成本地交付，3 项阻塞。尚未推送 M5、创建 M5 PR 或发布。每项任务的输入、提交和验证范围见同目录报告。

## 最终本地回归

两条 Spark 线分别在隔离目录执行 `./mvnw -Pspark-版本 -pl assembly -am clean verify` 和 `dev/spark/pack.py --freeze`。每条线两个 JDK 重用同一构建清单，按 `bash dev/spark/verify.sh LINE BUNDLE RESULTS` 执行。`python3.11 dev/spark/matrix.py specs/reports/5.0.0/M5/matrix` 检查通过。

| Spark | Scala | JDK 结果 | Hadoop |
| --- | --- | --- | --- |
| 3.5.8 | 2.12.18 | [11 通过](matrix/3.5-jdk11.json)、[17 通过](matrix/3.5-jdk17.json) | 3.3.4 |
| 4.1.2 | 2.13.17 | [17 通过](matrix/4.1-jdk17.json)、[21 通过](matrix/4.1-jdk21.json) | 3.4.3 |

外部服务按任务单独运行，未纳入通用矩阵。连接预算以 Driver 共享对象为界，测试为 local[4]。PostgreSQL 覆盖发布使用单连接事务和临时表，会持锁并通过 Driver 传输，不支持的覆盖请求会拒绝。回执丢失仅阻断当前任务的再次尝试，不能防止外部重复提交。

[S3A 与 HDFS](TASK-FILE-001.md) 验证使用本机 MinIO 和 MiniDFSCluster，不涵盖 AWS 托管端点。Spark 4.1 的 S3A 运行时需另行提供。湖表验证使用独立运行时和本地仓库，详见 [使用说明](../../../../connectors/lake/README.md)。

## 仍阻断质量检查的任务

| 任务 | 已验证 | 恢复条件 |
| --- | --- | --- |
| [FR-JDBC-005](TASK-JDBC-006.md) | Oracle Free 23 四组均通过 | SQL Server Developer 模拟启动退出 139，需可运行的 SQL Server 测试实例 |
| [FR-FILE-002](TASK-FILE-002.md) | MinIO 别名读写和端点缺失拒绝 | 独立 OSS 测试桶，同键交叉核对 |
| [FR-OLAP-001](TASK-OLAP-001.md) | Spark 3.5 回归入口编译和缺配置阻断 | Doris、StarRocks 真实服务与匹配插件，读写和失败隔离分别核对 |

`tools/requirements/ci.sh quality` 的基础校验和 27 项工具测试通过，质量检查准确列出上表三项阻塞。保留阻塞，未放宽门禁。任务报告不等同于候选包发布证据。
