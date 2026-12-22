# TASK-TEST-008 双组隔离与取消

测试实现 0859bece9b8b8f4d709f2de56b935e5cb2ade5c8

TR-TEST-006 / TDS-TEST-004 / AC-TR-TEST-006-02 / TC-TEST-010。被测产品 08c58529ef94a3ef667cd1ba0cbcdd0cb812a620。按[组件回放](../../../../dev/risks/components.md)运行 components.py 和 review_local.py，预期只终止已确认位于写入等待点的一组，剩余组能完成同名表与文件操作。

## 环境与步骤

JDK 17 执行 ./mvnw -o -ntp -B -gs /tmp/dtc/settings.xml -Pspark-LINE -pl assembly -am clean package。每条线使用对应外部 Spark jars 与 runtime 快照，4.1 按 dev/spark/storage.md 追加 S3A 依赖。Docker linux/arm64、PostgreSQL 16、MySQL 8.0、AWS CLI 2.28.11。MinIO 镜像拉取失败后从 Go 模块 github.com/minio/minio@v0.0.0-20260212201848-7aac2a2c5b7c 构建，模块校验 h1:/qdoYujxF5MBLDMVLeiYJ/7fBa1HikX39Dvzb9Ji8pA=。Go 1.27.0，GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -trimpath -o minio .，使用 scratch 仅复制可执行文件作为入口。测试镜像未发布。运行清单和三个镜像 ID 见[汇总](isolation-review.json)。

## 结果和评审

Spark 3.5.8 / JDK 11、17 与 Spark 4.1.2 / JDK 17、21 全部通过。每组合成两套独立数据，六个动态回环端口、两张网络，各自使用独立目录及随机凭据。两组分别经 SQL 读写同名 MinIO CSV、PostgreSQL 到 MySQL，独立 JDBC 与 AWS CLI 回读匹配。第一组在反向写入触发器的 PgSleep 中被终止，退出 143。清理第一组后第二组三个容器 ID 均未改变，MySQL 到 PostgreSQL 反向写入与独立回读通过。日志没有检出本次生成的明文凭据。四组回收后按标签复核没有残留容器或网络。

在一次性网络上另测看护管道 EOF，指定网络被回收、另一个网络仍在。未模拟整台宿主崩溃。tools/requirements/ci.sh quality 实测 49 项通过。两条线各一次探测后统一按 attempt 2 重跑。[24 份脱敏报告](isolation-raw.jsonl) 每行含 LF，其 SHA256 与汇总逐条匹配。读写方向共用对应传输，均为 REVIEW_REQUIRED，未回写正式 EV。未变更用户命令、产品运行时、手册或正式门禁。未验证真实 OSS、托管 AWS 及本轮范围外数据库。
