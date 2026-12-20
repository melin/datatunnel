# TASK-SDK-001 · NFR-SDK-001

实现提交 `50c4595788547f5f9a8cd744b75295aed291540f`，设计 TDS-JOB-001。

## 预期

创建任务并反序列化报告，核对类路径没有 Spark、Scala、Hadoop。移除集群环境变量后再次运行，核对仍能离线读取任务和报告。

## 实测

独立模块只依赖 Jackson，清空环境后在 JDK 11 创建不可变任务并读取报告，拒绝运行句柄和明文口令。

./mvnw -pl sdk clean verify 通过，以 env -i 运行 JDK 11 JUnitCore OfflineTest 通过。无 Spark、Scala 或 Hadoop。仅验证离线契约。
