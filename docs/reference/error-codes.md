# 错误码与退出状态

[DataTunnel](../../README.md) › [手册](../README.md) › 错误码与退出状态

0 SUCCEEDED 表示对应命令成功，2 INVALID 表示参数错误，3 FAILED 表示执行失败，4 PARTIAL 需要人工核对，5 CANCELLED 需确认外部副作用。非单条 JSON、缺状态或退出码矛盾按协议错误处理。


调度器读取标准输出的 errorCode、stage、guide、retryable 和进程退出码。错误报告不复制异常消息、SQL、口令或连接 URL。所有错误默认禁止自动重试。不要将完整连接参数写到工单。

## DT-ARG

配置或任务参数不合法。核对命令、输入文件、字段类型、单环境覆盖和凭据引用是否存在。先重新 validate，确认尚未启动写入后再提交。

## DT-DEP

启动依赖不足。核对 JAVA_HOME、Spark 和 Scala 版本、核心包、插件及驱动。修复并验证依赖后，确认没有运行中的旧实例再提交。

## DT-RUN

执行期间发生故障。核对隔离源表、目标表、权限、键范围以及作业状态。只有确认本次未写入且故障已消除后才允许人工重提。

## DT-COMMIT-UNKNOWN

写入期间失败、提交回执丢失或已知部分成功。冻结调度和回退，保留原始目标与最后一次成功范围。核对目标键集、事务日志和提交凭证，决定补偿或人工恢复。禁止自动重试 APPEND。

## DT-UNKNOWN

无法归类故障。保留脱敏输入摘要、构件标识和退出码。先排查进程终止及报告完整性，未查明提交状态时按 DT-COMMIT-UNKNOWN 处理。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
