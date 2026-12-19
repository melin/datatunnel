# 04 · 总体架构与执行流程

[规划首页](README.md) · [决策索引](16-decision-records.md) · 已确认规划，非当前发行说明

## 一份定义，两类运行环境

上层平台可以在无 Spark 的进程中生成任务定义、做静态校验并读取结果。在实际集群中，Driver 负责解析本次运行的资源和能力，Executor 执行分布式读写。引擎不要求独立服务常驻。

```mermaid
flowchart TB
  SQL[Spark SQL 扩展] --> Parser[DataTunnel Parser]
  Parser --> Spec[JobSpec]
  SDK[Java SDK] --> Spec
  JSON[JSON 配置] --> Spec
  CLI[CLI] --> JSON
  CLI --> Parser
  Spec --> Check[静态校验与环境预检]
  Registry[Connector Registry] --> Check
  Provider[数据源与参数提供者] --> Check
  Check --> Plan[ExecutionPlan]
  Plan --> Runtime[Driver 运行时]
  Runtime --> State[StateStore 与提交记录]
  Runtime --> Events[指标和事件]
  Runtime --> IO[Source 与 Sink]
  IO --> Adapter[Spark Adapter]
  Adapter --> S35[Spark 3.5]
  Adapter --> S41[Spark 4.1]
```

图示表达运行调用关系。编译依赖以[模块设计](12-project-refactoring.md)为准。

## 五个边界对象

| 对象 | 最少携带的信息 | 禁止混入 |
|---|---|---|
| JobSpec | specVersion、稳定身份、输入、变换、目标、运行策略、参数引用 | SparkSession、已解析密钥、连接句柄 |
| ConnectorDescriptor | 标识、别名、类型化参数、支持方向、版本和静态能力 | 某张目标表才有的环境结论 |
| ExecutionPlan | 已选策略、参数来源、分片、目标、保障等级、警告、环境指纹 | 密钥原文和无法重建的运行句柄 |
| RunContext | Run、Task、Attempt 标识，本次窗口、租约、取消信号和运行资源 | 其他任务的临时视图和连接 |
| RunReport | 结果、提交凭证引用、核对状态、错误分类、可恢复动作 | 未经处理的原始行、连接口令 |

## 端到端执行

1. **解析**。SQL、JSON 和 Builder 都产出 JobSpec，保留字段来源便于定位错误。普通 Spark SQL 交给原生 Parser。
2. **静态校验**。检查版本、必填项、类型、参数冲突、目标标识唯一性。可离线运行。依赖真实表信息的规则标记待查。
3. **环境预检**。解析逻辑数据源，确认插件与 Driver、Executor 一致，读取表结构和必要权限信息。校验可用保障不低于用户要求。
4. **计划**。选择窗口策略、字段映射、并发预算和各目标发布方法。EXPLAIN 只输出脱敏计划，不建表、不推进状态。实际运行获得租约后重新核对位点及表版本，冻结本次窗口与配置指纹。
5. **执行**。按表建立隔离上下文，读取并执行 Spark 投影或查询，必要时可靠物化。逐目标检查、写入、校验和发布。失败时保留目标级证据。
6. **收尾**。将提交结果与位点关联，生成报告，释放视图、连接、缓存和租约。恢复所需的暂存数据在确认无引用后清理。

## 失败时由谁处理

| 故障 | 负责组件 | 用户看到的结果 |
|---|---|---|
| 语法不合法、插件缺失 | Parser / Registry | 精确语句位置或缺失的插件坐标，未发起写入 |
| 能力不足、目标表缺键 | Validator | 具体冲突和可选策略，不自动降低一致性 |
| Spark Task 瞬时故障 | Spark 和写入适配器 | 保留尝试记录，避免重复计入提交 |
| 表级错误 | Runtime | 按失败策略停止或继续，其他表结果可查 |
| 目标已发布但状态写失败 | 提交协调逻辑 | 标记待核实，读取发布凭证后决定是否补记 |
| 跨 Application 重试 | 上层平台调用恢复接口 | 沿用原窗口和稳定单元身份，不能以新任务掩盖旧提交 |

## 可验证的切片

首条链路用同一份 MySQL 订单快照分别经 SQL、JSON、SDK 写入隔离目标。对比规范化 JobSpec、目标行集、金额聚合及事件顺序。把同一链路换成缺少目标插件的环境，要求在读取业务数据前失败。把写入后的回执丢弃，要求报告区分“未写入”和“结果待核实”。

下一篇 · [Spark 双版本兼容设计](05-spark-compatibility.md)
