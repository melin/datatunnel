# YARN 部署参考

[DataTunnel](../../README.md) › [手册](../README.md) › YARN 部署参考

仅供宿主集成评估，尚无集群认证。先确认 HADOOP_CONF_DIR、队列、代理用户及执行节点访问存储的权限。使用[提交模板](spark-submit.md)时将 master 改为 yarn，按调度策略选择 --deploy-mode cluster 与 --queue。

Driver 在容器内启动，不能依赖客户端本地路径。通过受控分发提供插件，凭据交由集群机制管理。先查 application 日志与两端类加载，再用隔离目录核对一行数据。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
