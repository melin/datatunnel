# 安装与发现插件

[DataTunnel](../../README.md) › [手册](../README.md) › 安装与发现插件

按[安装步骤](../getting-started/installation.md)解压。内置连接器分目录放在 connectors 下。核心包与连接器必须来自同一次构建。外部数据库驱动单独放入 drivers，勿混用多版驱动。

在安装根运行 `bin/datatunnel plugins list`。按名称、方向、source、version、status 和 certification 对照[矩阵](../connectors/README.md)。服务冲突时排除重复实现并重新构建。MISSING_DRIVER 需取得授权驱动并重新验证构件。自研插件先在[隔离宿主](../development/connector-development.md)测试。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
