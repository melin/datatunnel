# TASK-SQL-002 · FR-SQL-002

实现提交 `8a06f711f2c646eb5fc74e285781e06ee63b69c8`，设计 TDS-SQL-001。

## 预期

执行历史 TRANSFORM，核对返回过滤结果且不叠加自动列映射。缺少源视图名称，核对写目标前给出兼容诊断。

## 实测

旧包复现 transform view leaked。Replay 的带引号过滤保留 kept=1，不追加映射。原有两处 TRANSFORM 视图均已清理，缺失名称时提前拒绝且无输出。

本地 macOS arm64，Spark 3.5.8 × JDK 11/17、4.1.2 × JDK 17/21。可通过 bash dev/spark/verify.sh LINE BUNDLE 重放。未在 GitHub 或生产环境运行 M3。 使用 core 增量包和既有连接器，未覆盖 Kafka 长运行。
