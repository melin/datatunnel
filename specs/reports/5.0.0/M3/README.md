# M3 本地回归

在 [M2 远程验证](../M2/remote.md) 通过后实施。测试基线 `d28588d9d518517630c5e5b60a9c1a856864023d`。使用 macOS arm64 隔离目录构建，已对照两个目录的 core/src 和 sdk/src 与基线一致。构建过程中同步工作区源码，包内 Git 元信息不可用作发布身份。

| Spark | Scala | Hadoop | JDK 运行结果 |
|---|---|---|---|
| 3.5.8 | 2.12.18 | 3.3.4 | [11 通过](matrix/3.5-jdk11.json) · [17 通过](matrix/3.5-jdk17.json) |
| 4.1.2 | 2.13.17 | 3.4.3 | [17 通过](matrix/4.1-jdk17.json) · [21 通过](matrix/4.1-jdk21.json) |

按 [矩阵说明](../../../../dev/spark/README.md) 使用 JDK 17 执行双线 Maven clean verify、pack.py 和 CheckClasspath。每组执行 `bash dev/spark/verify.sh LINE BUNDLE RESULTS`。运行 `python3.11 dev/spark/matrix.py specs/reports/5.0.0/M3/matrix` 可复核相同 Spark 版本下的两组构件清单摘要一致。

- [旧 SQL](TASK-SQL-001.md)、[TRANSFORM](TASK-SQL-002.md)、[列映射](TASK-SQL-004.md) 的最终语料共十条，另校验三个错误分支。
- [绑定](TASK-CORE-002.md) 和 [只读预检](TASK-SQL-003.md) 使用 H2。SQL、JSON、Builder 三入口全量追加结果一致。
- [原生对照](TASK-COMPAT-002.md) 和 [差异阻断](TASK-COMPAT-003.md) 每组七个场景，零差异。见 [一致输出](native.tsv)。
- 既有会话隔离、Catalog、重试统计及 DistCp 冒烟均通过。治理工具 27 项测试通过。

六项需求为 IMPLEMENTED。M3 未推送、未运行托管矩阵，未进行生产环境或外部数据库认证。此记录不替代候选包验收。
