# TASK-FILE-001 · FR-FILE-001

实现提交 `6185d942616a493ff343ef41d577b184cfeca950`，设计 TDS-JDBC-002。

## 预期

分别以 CSV、Parquet 写入再读取，核对行集、表头与旧 fileCount 行为可核对。选择未支持的存储格式组合，核对拒绝执行且不留下成功标记。

## 实测

HDFS 与 S3 插件分别按 CSV、Parquet 写入和回读两行，列名及行值一致，fileCount=1 均为单文件。双列 TEXT 被拒且不产生 _SUCCESS。

按 dev/spark/storage.md 运行 StorageChecks。Spark 3.5 JDK11/17、4.1 JDK17/21。MiniDFSCluster 3.4.3 和 S3A 协议实际对接本地 MinIO 2025-10-15。4.1 由宿主补齐 S3A 依赖。AWS 端点、OSS、MINIO 别名及覆盖不在这次结果内。
