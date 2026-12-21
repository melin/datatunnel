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

## 依赖隔离

每条运行线只选一个活动版本，多个服务名可共享同一物理模块。命令行提交按 SOURCE 和 SINK 的服务名选取模块。交互会话在启动时固定可用插件。共享的 Java、Spark、Scala、Hadoop、日志、API 与 SDK 由宿主提供。插件私有 JAR 随作业分发，Driver 和 Executor 按相同顺序复核摘要并加载。含共享 API 副本、私带 JDBC 服务或需要原生库的外部包会被拒绝。这个机制不提供不可信代码沙箱。

数据库驱动默认来自安装目录的 drivers，可通过 DATATUNNEL_DRIVERS_DIR 指定一个独立目录。不要重复放置同一驱动。
