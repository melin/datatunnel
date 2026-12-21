# 离线依赖准备

[DataTunnel](../../README.md) › [手册](../README.md) › 离线依赖准备

准备匹配 release.json 的外置 Spark 和 JDK。将标准包、归档摘要和组织批准的 JDBC 驱动分别传入离线环境。按[安装步骤](../getting-started/installation.md)核对摘要，再将驱动放在 drivers 目录。驱动版本、许可和来源须独立核实，不能只凭文件名判断。

在 drivers 目录执行 `shasum -a 256 *.jar > SHA256SUMS` 可锁定已核验的文件。只在确认来源和摘要后生成锁文件。使用 `bin/datatunnel doctor --verbose --connector h2` 检查指定驱动的服务声明、版本和锁定状态。诊断不会连接数据库。

保持 lib 与 connectors 原样。不要将另一版本的 Spark、Scala、Core 或插件放入驱动目录。部署前用 doctor 检查本地依赖，实际读写仍需在隔离数据上验证。

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
