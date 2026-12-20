# TASK-SQL-003 · FR-SQL-003

实现提交 `8c14f33c855e7856164c17cfec0ae0bbd82f3dd6`，设计 TDS-SQL-002。

## 预期

执行 VALIDATE 和 EXPLAIN，核对报告能力、列差异和计划，目标和位点均未变。插件缺失或无法探测权限，核对缺失插件时报错，未知权限不伪报通过。

## 实测

BindingChecks 的 VALIDATE 与 EXPLAIN 均报告 FULL、AT_LEAST_ONCE、两列缺失或不可见、权限 UNKNOWN。缺失目标仍不存在，空表零行，位点 81 未改。无驱动时在业务读取前拒绝。

本地 macOS arm64，Spark 3.5.8 × JDK 11/17、4.1.2 × JDK 17/21。可通过 bash dev/spark/verify.sh LINE BUNDLE 重放。未在 GitHub 或生产环境运行 M3。 本地 H2，未测试远端权限或厂商驱动。只比较声明列的元数据，不用试写推断权限。
