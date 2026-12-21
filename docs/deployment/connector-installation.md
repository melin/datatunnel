# 安装与发现插件

[DataTunnel](../../README.md) › [手册](../README.md) › 安装与发现插件

按[安装步骤](../getting-started/installation.md)解压。内置连接器分目录放在 connectors 下。核心包与连接器必须来自同一次构建。外部数据库驱动单独放入 drivers，勿混用多版驱动。

在安装根运行 `bin/datatunnel plugins list`。按名称、方向、source、version、status 和 certification 对照[矩阵](../connectors/README.md)。服务冲突时排除重复实现并重新构建。MISSING_DRIVER 需取得授权驱动并重新验证构件。自研插件先在[隔离宿主](../development/connector-development.md)测试。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)

## 离线版本管理

设置 DATATUNNEL_CONNECTORS_DIR 指向自己的可写目录，默认使用 ~/.datatunnel/connectors。按 Spark 运行线分别保存。只安装从可信渠道核对过的插件，摘要不提供来源认证。下面以[单独构建](../getting-started/build.md#单独构建插件)的 Hive ZIP 为例，HIVE_ZIP 指向归档文件。

```bash
bin/datatunnel plugins install "$HIVE_ZIP"
bin/datatunnel plugins versions hive
bin/datatunnel plugins verify hive 5.0.0-SNAPSHOT
bin/datatunnel plugins activate hive 5.0.0-SNAPSHOT
bin/datatunnel plugins info hive
bin/datatunnel plugins list
```

安装与激活分开。新进程使用激活版本，已启动进程继续使用原快照。激活另一个版本后，使用 `bin/datatunnel plugins rollback hive` 切回上一个仍存在的版本。确认不再需要回退后，使用 `bin/datatunnel plugins remove hive 1.0.0` 删除闲置版本。当前版本或持有运行锁的版本无法删除。请使用支持文件锁与同盘原子移动的本地文件系统。
