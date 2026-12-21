# 离线依赖准备

[DataTunnel](../../README.md) › [手册](../README.md) › 离线依赖准备

按 release.json 的 external 逐项准备相同相对路径和 SHA-256。OFFLINE_DEPS 下保留 lib 与 spark 两个子目录。来源须可信且具备使用授权，不能只凭文件名推断一致。

使用同一构建的 bundle 可以进行本机试装。dist 不含该目录。缺少任何外部库或发现摘要变化，先核实来源，在新目录重新安装。不要向锁定目录手动添加 JAR。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
