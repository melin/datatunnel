# TASK-JDBC-003 · TR-JDBC-001

实现提交 `493815e8734b935e96e540b48512cf9e6666e034`，设计 TDS-JDBC-001。

## 预期

通过 Dialect SPI 查询元数据并读写，核对两端驱动一致，标识符正确引用。驱动缺失或 Scala 构件冲突，核对预检报告缺失组件，不部分启动。

## 实测

DriverChecks 在每组 local-cluster 两个独立 executor JVM 完成八次外部驱动读写，H2 2.3.232 版本一致，保留字 select 通过引用和元数据核对。缺失文件、缺少驱动类、Scala 冲突在 addFile 前拒绝。

macOS arm64 本地 Spark 3.5.8 × JDK 11/17、4.1.2 × JDK 17/21。使用隔离目录编译并优先加载变更类，完整构件可用 bash dev/spark/verify.sh LINE BUNDLE 重放。未在 GitHub 或生产环境执行 M4。 通过 dev/spark/drivers.sh 从共享类路径去除 H2。首轮启动器未定位 Scala，显式指定目标版本后通过。两个进程在同一主机，未验证跨主机网络。
