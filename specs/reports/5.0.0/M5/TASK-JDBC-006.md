# TASK-JDBC-006 · FR-JDBC-005

实现提交 `ed55d9bb99e9359123ad52c0949f61c298ccb0ff`，设计 TDS-CONN-002。2026-12-20 完成本地复测。见 [8 次执行的断言、退出码和日志摘要](jdbc-006.json)。每次执行的构建清单摘要都与 [M5 矩阵](README.md) 对应。

## 结果

| 数据库 | JDBC 驱动 | Spark 3.5.8 × JDK 11、17 | Spark 4.1.2 × JDK 17、21 |
| --- | --- | --- | --- |
| Oracle AI Database 26ai Free 23.26.4.0.0 | 23.9.0.25.07 | 两组读写与精度拒绝通过 | 两组读写与精度拒绝通过 |
| SQL Server 2022 Developer CU28-GDR 16.0.4335.5 | 13.2.0.0 | 两组读写与精度拒绝通过 | 两组读写与精度拒绝通过 |

- AC-FR-JDBC-005-01 / TC-JDBC-011 使用新建空表，主键列为保留字 `ORDER`。预期追加一行后按键回读，金额完全一致。8 次均只读到键 1 和 DECIMAL(36,12) 值 `123456789012345678901234.123456789012`。
- AC-FR-JDBC-005-02 / TC-JDBC-012 尝试写入键 2 和 DECIMAL(37,13) 值 `0.0000000000001`。预期拒绝精度损失。8 次均返回 `Unsafe decimal conversion`，复查目标仍为一行。脚本最终删除临时表，复核两个测试库的测试表残留均为 0。

## 重放与环境

对每条 Spark 线和 JDK 设置 JAVA_HOME 和对应冻结包 BUNDLE。仅使用回环地址和一次性测试库，通过 M5_USER、M5_PASSWORD 提供各自的凭据。Oracle 使用 FREEPDB1，SQL Server 使用预建的 m5 库。测试入口见 [DialectChecks.java](../../../../dev/spark/DialectChecks.java)。

```bash
bash dev/spark/dialects.sh "$BUNDLE" ORACLE "$ORACLE_PORT"
bash dev/spark/dialects.sh "$BUNDLE" SQLSERVER "$SQLSERVER_PORT"
```

Oracle 使用 gvenzl/oracle-free:23-slim-faststart。SQL Server 镜像 mcr.microsoft.com/mssql/server:2022-latest 的摘要为 `sha256:aa8b3d8c1fcfbc2613c30c9f47df4cdb83cca7d1af3793809be23d9268dc8aff`。先前 Docker Desktop 的默认 QEMU 和 QEMU_CPU=max 均在数据库就绪前退出 139。复测使用独立 Lima 1.0.7 实例，Apple VZ、Alpine 3.21 aarch64、Rosetta binfmt 和 Docker 27.3.1。以 linux/amd64 启动已接受许可的 Developer 容器，访客端口 1433 仅映射至本机 127.0.0.1:19433。

范围限于本机 Spark local[2] 的 JDBC 追加、回读和指定转换边界。未验证生产集群、其他版本或其他写模式。此记录不签署发行版兼容性。
