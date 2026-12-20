# M4 本地回归

M3 [远端检查](../M3/remote.md) 成功后开始。回归基线 `41741a751190956e8a7c2bc8c46808a59f1746f4`。在 macOS arm64 使用 JDK 17、独立工作目录和依赖缓存执行两次 clean verify。两份构建的 api、common、core 源目录均与基线相同。构建目录通过同步源码准备，包内 Git 元信息不用于发布。

| Spark | Scala | JDK 与结果摘要 |
|---|---|---|
| 3.5.8 | 2.12.18 | [11](matrix/3.5-jdk11.txt) · [17](matrix/3.5-jdk17.txt) |
| 4.1.2 | 2.13.17 | [17](matrix/4.1-jdk17.txt) · [21](matrix/4.1-jdk21.txt) |

按 [矩阵说明](../../../../dev/spark/README.md) 使用 pack.py 冻结构件，执行 CheckClasspath 和 `bash dev/spark/verify.sh LINE BUNDLE RESULTS`。四个组合全部通过。同版本两组构件清单一致。可运行 `python3.11 dev/spark/matrix.py specs/reports/5.0.0/M4/matrix` 复核摘要。

- [注册](TASK-CONN-002.md)、[条件能力](TASK-CONN-003.md)、[Bee 兼容](TASK-CONN-004.md) 核验别名、方向、约束变化和版本拒绝。UPSERT 使用参考插件与 H2，未对其他数据库宣称支持。
- [驱动分发](TASK-JDBC-003.md) 使用本机两个独立执行器进程，移除共享 H2 后分发私有驱动。没有跨主机验证。[查询与范围读取](TASK-JDBC-002.md) 单独使用 Spark 内置 JDBC，复制 8 行并按主键和金额核对。
- [参数描述](TASK-SDK-002.md) 和 [只读 TCK](TASK-SDK-003.md) 使用[示例工程](../../../../dev/plugin/README.md)。认证范围只含该示例读方向。
- 原生 SQL 七个场景零差异，历史 SQL、绑定、执行重试及 DistCp 冒烟通过。FRS 工具 27 个测试通过。

需求状态为 IMPLEMENTED。此记录不代替候选构件验收，M4 未推送、未执行 GitHub Actions。
