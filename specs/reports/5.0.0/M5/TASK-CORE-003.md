# TASK-CORE-003 · FR-CORE-003

实现提交 `0c946e520f374ea0caac5b1d3098f0b20d880d09`，设计 TDS-JDBC-002。

## 预期

将 Hive 查询结果分别写入隔离表及 Log，核对行集一致且 Log 描述只声明写入。将 Log 作为读取端，核对按方向明确拒绝。

## 实测

两个查询结果行完全相同，Log 读取抛出 Missing source，既有 PluginChecks 检查 WRITE 描述。。

使用 M4 构建包及 verify.sh 同参数编译运行 HiveChecks，3.5 JDK11/17、4.1 JDK17/21 均通过。仅临时 Spark Catalog 和 Parquet 表，未测远程 HMS 或覆盖。
