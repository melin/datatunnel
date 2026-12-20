# TASK-REC-001 · NFR-REC-001

实现提交 `b1b4372276f95013aa61ea046638bbe22faa1b52`，设计 TDS-COMMIT-001。

## 预期

触发任务级重试判定，核对停止重复追加并标出待核实范围。读取中断或 Executor 重试，核对缺失输入不能当空表，尝试行数不重复累计为提交。

## 实测

在 H2 实际追加 3 行后注入回执丢失，nextAttempt 拒绝，报告保留核实单元和 runId，提交计数 UNKNOWN。读取中断没有调用 sink，允许新的读取尝试。

按 verify.sh 的 ReportChecks 执行，Spark 3.5.8 JDK11/17 与 4.1.2 JDK17/21 均通过。仅 SparkRun 单次任务边界，进入 sink 即保守阻断。无跨重启保证，外部手动重提仍需人工核实。
