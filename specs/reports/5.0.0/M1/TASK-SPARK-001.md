# TASK-SPARK-001 · TR-SPARK-001

实现提交 `401c29405b2484ac37375519ffc7da23e5af7802`，设计 TDS-SPARK-001。

## 预期

双线按版本装配解析器并拒绝错配。

## 实测

历史四例均通过，4.1 独立装载旧版 ANTLR，反向版本被拒绝。

JDK 17 开发验证，运行 `BridgeChecks + dev/compat/Replay.java`。最终程序集四组合复验见 TASK-SPARK-005。
