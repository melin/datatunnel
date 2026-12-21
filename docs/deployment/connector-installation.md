# 安装与发现插件

[DataTunnel](../../README.md) › [手册](../README.md) › 安装与发现插件

使用同次构建、同条线的 Connector ZIP，按[完整安装](../getting-started/installation.md)执行 install.py，再运行 `python3.11 install.py --verify`。

在安装根运行 `bin/datatunnel plugins list`。按名称、方向、source、version、status 和 certification 对照[矩阵](../connectors/README.md)。服务冲突时排除重复实现并重新构建。MISSING_DRIVER 需取得授权驱动并重新验证构件。自研插件先在[隔离宿主](../development/connector-development.md)测试。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
