# SQL 使用流程

[DataTunnel](../../README.md) › [手册](../README.md) › SQL 使用流程

先选[语法入口](../sql/README.md)。在 Spark 会话中注册扩展，运行 DATATUNNEL HELP 查看具体方向。先以 Log 代替真实 Sink 核对脱敏数据，再准备隔离目标。

Job SQL 可用 CLI 预检。Connector SQL 的外部引用要由宿主处理，不能交给 Job SQL 的绑定解析器。普通 SELECT 仍由 Spark 执行。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
