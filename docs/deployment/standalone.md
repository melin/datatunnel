# Spark Standalone 提交

[手册](../README.md) › Standalone

先在本机运行[快速入门](../../README.md)。集群各节点须使用同一运行线，Worker 必须能回连提交机上的 Driver。使用隔离的 Master，并把 SPARK_MASTER_URL 设为它提供的 spark:// 地址。

```bash
printf 'sample\n' > fixture.txt
bin/datatunnel sql --master "$SPARK_MASTER_URL" --deploy-mode client \
  --files "$PWD/fixture.txt" -f examples/sql/quick-start.sql
```

保持终端在线。核对返回行的编号 1 和金额 10.20。用标准错误中的 applicationId 对照 Master 和 Worker 日志。--files 与 --jars 使用本地可读文件，多项用逗号分隔，避免重名。仅加载受信任的 JAR，禁止通过这些参数传递凭据。运行前会在 Driver 和一个 Executor 任务中核对资源摘要，不能据此推断每台机器都已检查。

CLI 使用 client 模式。Standalone 不提供 CLI 离线查询和取消。连接丢失时请核对集群日志和目标数据，不能因客户端退出就重提写入。
