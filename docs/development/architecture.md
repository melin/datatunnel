# 执行架构

[DataTunnel](../../README.md) › [手册](../README.md) › 执行架构

```mermaid
flowchart TD
  Session[SparkSession] --> Parser[DataTunnelSqlParser]
  Parser --> Native[Spark 原生解析器]
  Parser --> Registry[ConnectorRegistry]
  Registry --> Reader[Source] --> View[Dataset / TRANSFORM] --> Writer[Sink]
  Parser --> Jobs[SparkJobs]
  SDK[JobSql / JobJson] --> Jobs --> Report[RunReport]
```

公共 SDK 面向 Java 11。Spark 相关实现位于 core，版本差异通过适配层处理。Connector 方向由 SPI 描述，发行物选择的模块可能少于源码。命令执行需要触发 action，解析阶段不应承担外部写入。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
