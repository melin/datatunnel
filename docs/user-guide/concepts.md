# 作业与会话

[DataTunnel](../../README.md) › [手册](../README.md) › 作业与会话

Source 负责读取，Sink 负责写入。一个 Spark 会话持有目录、临时视图和扩展。连接器运行时读取插件配置，JobSpec 则由宿主解析连接引用。两类输入不能直接拼接。

## 选择边界

把数据库订单写到仓库可用 Connector SQL。需要调度器获取确定的退出码和报告时，选择 Job SQL 或 JSON。CLI 的 run 每次启动独立的 local[2] 会话，不能复用上一次创建的临时视图。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
