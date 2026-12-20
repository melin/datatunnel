# TASK-SQL-001 · FR-SQL-001

实现提交 `f61c57bb4097a0ba368757519157b1db5d67ce1c`，设计 TDS-SQL-001。

## 预期

解析并执行旧 SOURCE 与 SINK，核对等价投影及错误位置与语料一致。扩展语句中缺少右括号，核对报告扩展语法位置，不回退掩盖错误。

## 实测

M2 的注释用例从 AS 开始截断。修复后 Replay 六例全部匹配，含注释和嵌套 WITH 返回 key_id=7，缺右括号定位第 3 行第 30 列（从零计列）。

本地 macOS arm64，Spark 3.5.8 × JDK 11/17、4.1.2 × JDK 17/21。可通过 bash dev/spark/verify.sh LINE BUNDLE 重放。未在 GitHub 或生产环境运行 M3。 使用双线 Maven 构建的核心包，语料为 dev/compat/cases.tsv。
