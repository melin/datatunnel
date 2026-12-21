# YARN 部署参考

[DataTunnel](../../README.md) › [手册](../README.md) › YARN 部署参考

以下步骤用于隔离测试，尚无真实 YARN 认证。设置 HADOOP_HOME、HADOOP_CONF_DIR 和 YARN_QUEUE，确认 bin/yarn 可执行，提交用户有队列权限且执行节点可以回连客户端。使用与集群兼容的 Spark 和 JDK。

```bash
bin/datatunnel sql --master yarn --deploy-mode client --queue "$YARN_QUEUE" \
  -f examples/sql/quick-start.sql
```

Driver 在提交机运行，保持进程在线。资源限制见 [Standalone](standalone.md)。从标准错误复制本次 applicationId 到 APP_ID，在同一集群、同一身份下查询。取消命令只用于确认可中止的测试作业。

```bash
bin/datatunnel status --application-id "$APP_ID"
bin/datatunnel cancel --application-id "$APP_ID"
bin/datatunnel status --application-id "$APP_ID"
```

state 表示命令结果，applicationState 表示作业状态。只有确认 KILLED 才返回 CANCELLED。取消可能异步完成。UNKNOWN 时人工核对 ResourceManager、应用日志和目标批次，禁止自动重提。取消不会撤销已提交的数据。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
