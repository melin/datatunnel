# 故障排查清单

[DataTunnel](../../README.md) › [手册](../README.md) › 故障排查清单

1. 记录版本、JDK、构件摘要和退出码，隐藏完整 SQL、端点和凭据。运行 doctor 核对目录与依赖。

2. 语法错误检查命令入口、括号和引号。找不到插件先用 plugins list 区分缺包、别名冲突和缺驱动。

3. 检查绑定来源、表名大小写、列序及网络权限。H2 文件路径需绝对路径，CLI 子进程有独立工作目录。

4. 出现写入错误按[错误码](../reference/error-codes.md)与[恢复步骤](synchronization.md)处理，先查实际数据。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
