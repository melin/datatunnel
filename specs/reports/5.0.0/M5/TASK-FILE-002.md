# TASK-FILE-002 · FR-FILE-002

缺少独立 OSS 测试桶和端点，待 OSS 与 MinIO 使用相同键名交叉读写核对。

变更 `3366032d767b5ba39ea191ceac3555469e02a1f9`。按 dev/spark/storage.md 运行 storage.sh，分别以 MINIO 和 S3 指向本机 MinIO 2025-10-15。Spark 3.5 JDK11/17 和 4.1 JDK17/21 均通过 CSV 与 Parquet 单文件往返及 TEXT 拒绝。检查共享配置未泄漏测试端点，OSS 与 MINIO 仅提供 region 时均拒绝写入。不据此认证真实 OSS 或 AWS。
