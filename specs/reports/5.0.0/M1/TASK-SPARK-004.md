# TASK-SPARK-004 · TR-SPARK-004

实现提交 `401c29405b2484ac37375519ffc7da23e5af7802`，设计 TDS-SPARK-001。

## 预期

并发执行和重试隔离。

## 实测

两执行分别读取 3 和 11 行，重试两次尝试一次成功，提交量 UNKNOWN，旧指标 R04 留待 M2.3。

JDK 17 开发验证，运行 `ExecutionChecks`。最终程序集四组合复验见 TASK-SPARK-005。
