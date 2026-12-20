# 文件集成重放

为每组 Spark 和 JDK 指定 JAVA_HOME、BUNDLE，在项目根运行。脚本只接受回环地址和测试桶，在随机生成的 orders 子目录下写入并清理。

* HDFS 用独立进程启动 `MiniHdfs.java`。使用 JDK 11 和 Maven 解析的 `org.apache.hadoop:hadoop-minicluster:3.4.3`、`junit:junit:4.13.2` 及传递依赖，在空临时目录执行 `javac -cp "$CP" -d . "$REPO/dev/spark/MiniHdfs.java"` 和 `java -Xmx768m -cp ".:$CP" MiniHdfs`。等到生成 uri 文件，运行 `bash dev/spark/storage.sh "$BUNDLE" "$(cat "$WORK/uri")"`。完成后 `touch "$WORK/stop"`。
* S3 使用 S3A 连接独立 MinIO 测试服务。为服务预建 dt-m5 桶，导出 M5_ENDPOINT 指向 `http://127.0.0.1:端口`，通过环境提供 M5_ACCESS、M5_SECRET，运行 `bash dev/spark/storage.sh "$BUNDLE" s3a://dt-m5`。Spark 4.1 需要通过 M5_S3_CP 提供 Hadoop AWS 3.4.3、analyticsaccelerator-s3 1.3.1、Reactive Streams 1.0.4 和 AWS SDK v2 2.42.20 的类路径。不要混用 3.5 包自带的 SDK v1。

验证两个订单的值、CSV 表头、Parquet 列名、单文件输出以及多列 TEXT 拒绝且无成功标记。仅验证 S3 协议和指定实现，不代表 AWS 托管服务、OSS 或存储别名已认证。

在上述 S3A 环境追加 `MINIO` 参数可通过 MinIO 别名重放。脚本也检查 OSS、MinIO 只给 region 而不给 endpoint 时拒绝写入，并检查共享 Hadoop 配置没有写入本次端点。真实 OSS 同键交叉验证仍需独立的测试桶。
