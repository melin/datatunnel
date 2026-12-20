# TASK-JDBC-006 · FR-JDBC-005

Oracle 已通过。SQL Server 2022 Developer 在当前 ARM64 Docker 的 amd64 模拟层启动失败，需可运行的独立 SQL Server 实例后恢复。

变更 `ed55d9bb99e9359123ad52c0949f61c298ccb0ff`，设计 TDS-CONN-002。使用 `bash dev/spark/dialects.sh "$BUNDLE" ORACLE "$PORT"` 对应的 Java 参数，提供 M5_USER、M5_PASSWORD 环境引用，目标为本地 Oracle Free 23 的 FREEPDB1，驱动 23.9.0.25.07。Spark 3.5.8 JDK 11/17、4.1.2 JDK 17/21 均能读写保留字 ORDER 和 DECIMAL(36,12)，超限 DECIMAL(37,13) 从静默舍入改为写前拒绝，目标仍只有一行。

SQL Server 镜像 `mcr.microsoft.com/mssql/server:2022-latest` 摘要 `sha256:aa8b3d8c1fcfbc2613c30c9f47df4cdb83cca7d1af3793809be23d9268dc8aff`。默认模拟与 QEMU_CPU=max 均在数据库就绪前出现 signal 11，退出码 139，OOMKilled 为 false。四个组合 SQL Server 读写均未执行。后续在有 m5 独立库的本地端口执行 `bash dev/spark/dialects.sh "$BUNDLE" SQLSERVER "$PORT"`。
