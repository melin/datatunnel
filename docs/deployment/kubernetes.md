# Kubernetes 部署参考

[DataTunnel](../../README.md) › [手册](../README.md) › Kubernetes 部署参考

仅供宿主 spark-submit 集成评估，CLI 不接受 k8s://，不提供 Pod 状态或取消接口，尚无集群认证。准备匹配 Spark、Scala、JDK 的不可变镜像。以 k8s:// 开头的集群 API 地址、cluster 模式、spark.kubernetes.namespace 和 spark.kubernetes.container.image 配置提交。

Driver 服务账号仅在指定命名空间管理本作业的 Executor Pod。Executor 使用独立低权限身份。将插件和配置以相同版本只读挂载到两端，分别设置 CPU、内存和临时存储上限。Driver Pod 消失时不能推断写入失败，禁止自动重提。两端使用一致的插件路径，密钥由平台挂载。检查 Pod 事件、DNS、网络策略和临时卷，先执行无写入查询。失败时保留诊断并按批次核实对象前缀。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
