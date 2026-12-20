# TASK-COMPAT-002 · NFR-COMPAT-002

实现提交 `08221a9c6b0e15ab8f17a0842307379976d5f792`，设计 TDS-SQL-003。

## 预期

执行普通 SELECT、WITH、DDL 与 DML，核对返回一致行集和目标变化。提交非法原生 SQL，核对保留原生错误位置。

## 实测

NativeChecks 两组独立 Session 的七个场景逐项一致，插入保留两个重复键，覆盖仅余 3,C，DROP 后表不存在，非法 WITH 保留原始错误位置。

本地 macOS arm64，Spark 3.5.8 × JDK 11/17、4.1.2 × JDK 17/21。可通过 bash dev/spark/verify.sh LINE BUNDLE 重放。未在 GitHub 或生产环境运行 M3。 使用隔离的本地 Parquet 仓库，未覆盖外部 Catalog。
