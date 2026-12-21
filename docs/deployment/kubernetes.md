# Kubernetes 部署参考

[DataTunnel](../../README.md) › [手册](../README.md) › Kubernetes 部署参考

仅供宿主集成评估，尚无集群认证。准备匹配 Spark、Scala、JDK 的不可变镜像。以 k8s:// 开头的集群 API 地址、cluster 模式、spark.kubernetes.namespace 和 spark.kubernetes.container.image 配置提交。

用受限服务账号启动 Driver。两端使用一致的插件路径，密钥由平台挂载。检查 Pod 事件、DNS、网络策略和临时卷，先执行无写入查询。失败时保留诊断并按批次核实对象前缀。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
