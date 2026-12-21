# 本地模式

[DataTunnel](../../README.md) › [手册](../README.md) › 本地模式

按[安装步骤](../getting-started/installation.md)设置 DT_HOME，保留匹配的外部 SPARK_HOME 和 JAVA_HOME。执行 `"$DT_HOME/bin/datatunnel" doctor` 后跑[订单演练](../getting-started/quick-start.md)。

CLI 默认 local[2]，供本机 JDBC 批处理使用。为每次试跑准备独立工作目录、临时空间和绝对路径。数据库和文件权限按实际运行用户验证。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
