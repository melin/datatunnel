# 插件开发

[DataTunnel](../../README.md) › [手册](../README.md) › 插件开发

按[只读插件工程](../../dev/plugin/README.md)实现 Source 和选项，方向分别登记到 META-INF/services 下对应的 DataTunnelSource 或 DataTunnelSink 文件，每行使用 name=完整类名。避免名称与别名冲突，禁止混入核心类。

优先用显式 OptionSchema 表达字段约束，既有 Bean 路径需验证 HELP 与运行时解析。分别构建两条线。在隔离类路径检查发现、装载、缺依赖和本地读写，再核对真实目标。新增服务同步独立页面、示例与矩阵。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
