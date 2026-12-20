# TASK-SQL-004 · FR-SQL-004

实现提交 `facb9b4d21500751a3a665f69afbd08b76b41184`，设计 TDS-SQL-003。

## 预期

执行位置映射及星号分支，核对每列值和列序符合原语义。显式字段数不符且无星号，核对拒绝写入并指明映射冲突。

## 实测

Replay 十条语料匹配。second_col,first_col 对应 1,A。源或目标使用星号均按给定样例返回 name,id 对应 A,1。显式二对一映射在写入前报告两侧列名。

本地 macOS arm64，Spark 3.5.8 × JDK 11/17、4.1.2 × JDK 17/21。可通过 bash dev/spark/verify.sh LINE BUNDLE 重放。未在 GitHub 或生产环境运行 M3。 沿用 CommonUtils.genOutputSql 已有行为，使用 Hive 临时输入与 Log 输出，未改动连接器写入语义。
