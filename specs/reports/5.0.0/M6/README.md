# M6 候选验收计划

以 [任务清单](../../../tasks/5.0.0/M6) 和 [补充交付顺序](../../../../docs/planning/15-development-plan.md) 为准。下表是验证计划，实际通过范围以每项报告的构件和实测环境为准。

| 任务 | 可独立核对的结果 |
| --- | --- |
| CLI-001、002 | 在两个独立进程中提交同一 SQL 和 JSON，分别回读有序键值与小数。预检前后比对目标，检查标准输出仅有一个 JSON 对象。调度器同时检查退出值、状态和报告完整性。 |
| CLI-004、006、OBS-003 | 对插件缺依赖、别名冲突、环境重名参数、未解析凭据、执行故障逐项注入错误。用无效标记检查日志和报告泄漏。 |
| RELEASE-001、CLI-003、005 | 干净目录检查两个运行包、独立 ZIP、SDK 坐标和许可。替换另一 Scala 线的构件、删除依赖并破坏清单，分别检查诊断。 |
| RELEASE-003、005 | 清空用户缓存后离线运行 HELP、预检与隔离写入。只有同一提交且两个构建和校验均成功才可生成候选集合。 |
| MIGRATION-001、002 | 以 RC1 和旧包对照同一快照，保留键集和位点。注入回执丢失时写入者数为零，正常切换后为一。 |
| RELEASE-002、004 | 对照构件摘要、兼容矩阵、中文文档、许可和验证记录。复核 M5 两项延期，未完成的组合不得登记为已认证。 |

运行组合为 Spark 3.5.8 / Scala 2.12.18 / JDK 11、17 和 Spark 4.1.2 / Scala 2.13.17 / JDK 17、21。使用同一条线的相同构件重复运行。开发包的本地结果不能直接转作 RC1 证据。

## 环境预检

在 M5 冻结的两个本地开发包上用 `python3.11 dev/spark/pack.py BUNDLE` 检查摘要并取得类路径，再运行 `java -cp "$CP" org.apache.spark.deploy.SparkSubmit --version`。四组均返回零且版本对应。此项只检查启动环境，不代表执行了 CLI 作业或集群认证。

## 本地试跑结论

[内部构件锁](rc1-local.json) 对应提交 `e06170690580397b6b65bb578d32f84624d43ac5`。本轮保留 5.0.0-SNAPSHOT 坐标，仅用于 RC1 内部试跑。没有创建正式标签或对外发行。不可把另一提交的 Actions 产物视为相同构件。

| Spark | Scala | 本地结果 | 服务发现 |
| --- | --- | --- | --- |
| 3.5.8 | 2.12.18 | [JDK 11](spark-3.5-jdk11.md) 和 [JDK 17](spark-3.5-jdk17.md) 通过 | 27 个名称 |
| 4.1.2 | 2.13.17 | [JDK 17](spark-4.1-jdk17.md) 和 [JDK 21](spark-4.1-jdk21.md) 通过 | 20 个名称 |

使用 `bash dev/spark/verify.sh LINE BUNDLE RESULTS` 运行四组完整回归，`python3.11 dev/spark/matrix.py specs/reports/5.0.0/M6/matrix` 核对同线两份包清单摘要一致。矩阵中的 manifest 绑定开发运行类路径，scope 中的摘要绑定发行集合 SHA256SUMS。另从同次构建的 dist 空目录安装后验证命令、HELP、DistCp、故障处理及历史语料。新增 11 个用例各 4 个环境共 44 份记录。发行清单、SDK 和单写演练的复现方式见 [构建指南](../../../../dev/release/README.md)。

### 远程验证与剩余门槛

[草稿 PR #12](https://github.com/melin/datatunnel/pull/12) 的 12 项检查通过。[候选构建](TASK-RELEASE-005.md) 已完成上传、下载与摘要复验。手动触发和下载包的四环境正式验收仍待执行。M5 的 OSS 与 Doris、StarRocks 缺口保留。`release-check 5.0.0` 返回 BLOCKED，文档、兼容、性能、安装、迁移和正式基线均未签署。任务交付不表示正式验收通过。
