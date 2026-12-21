# TASK-DOC-009 · 精简首次使用步骤并回放用户命令

需求 TR-DOC-009，设计 TDS-DOC-009，验收 AC-TR-DOC-009-01。

实现提交 e72413cd6c5bef0e1f5c2d442fa5690a8ab758c0

预期只使用匹配的外部 JDK、Spark 和标准包，五分钟内按 README 执行首跑。

在 macOS 的 3.5.8 + JDK 11/17 分别耗时 21/10 秒，4.1.2 + JDK 17/21 分别耗时 11/20 秒。四次均得到 1 和 10.20。仅统计本机一次回放，排除下载，不作为性能基线。

按运行线配置 JAVA_HOME、SPARK_HOME 后执行 `bash dev/distribution/first-run.sh assembly/target README.md`。脚本提取 README 的 Bash 命令，在新目录用归档和摘要校验、解压、诊断与执行。另在首跑任务演练转换和 H2。文档生成、检查与 9 项单测通过，共 102 页、1026 个本地链接、38 个服务和 85 个 SQL 文件。

评审修订用户入口、SDK 路径与 CLI 用法，并加入用户文档依赖回归检查。未认证外部数据库、对象存储和集群。Linux 无解释器环境由独立发行门禁核验。
