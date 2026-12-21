# 部署配置核对

[DataTunnel](../../README.md) › [手册](../README.md) › 部署配置核对

固定 JAVA_HOME 和 PATH，安装包使用锁定运行库，独立宿主则明确 SPARK_HOME。运行账户需要工作目录写权限、插件读取权限与端点访问权限。

Spark 配置在建立会话前指定。将会话时区固定为 UTC，记录大小写敏感与 ANSI 设置。将凭据配置与示例分离，避免在参数、事件日志或 UI 中泄露。详见[绑定](../user-guide/configuration.md)。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
