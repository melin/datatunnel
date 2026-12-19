# TASK-SPARK-003 · TR-SPARK-003

实现提交 `401c29405b2484ac37375519ffc7da23e5af7802`，设计 TDS-SPARK-001。

## 预期

保留异常分类和底层状态。

## 实测

两种方言签名均保留 23505 约束及 08006 连接分类，未连接真实 Kingbase。

JDK 17 开发验证，运行 `BridgeChecks`。最终程序集四组合复验见 TASK-SPARK-005。
