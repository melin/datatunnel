# 11 · 数据质量、指标与血缘

[规划首页](README.md) · [决策索引](16-decision-records.md) · 已确认规划，非当前发行说明

## 校验发生在哪里

| 阶段 | 检查 | 失败处理 |
|---|---|---|
| 提交前 | 字段、类型、键、权限及写入能力 | 无副作用地拒绝或标出未验证项 |
| 逐行转换 | 非空、长度、精度、日期与 JSON 格式 | 按行级策略处理，保留规则和来源位置 |
| 暂存后、发布前 | 本次输出、主键、空值比例、金额等聚合 | 未通过则保留旧数据，阻止发布和推进位点 |
| 发布后 | 核对提交凭证、分区可见性和实际结果 | 标记已发布且核对异常，禁止当作尚未写入而盲目重试 |

跨表业务规则、历史趋势和质量评分通过外部质量平台处理。5.0 先提供报告和事件，5.1 加入脏数据与基础提交核对，5.4 完善多目标校验与字段级血缘。

## 核对口径示例

某订单窗口读取 10,000 行，规则隔离 8 行，业务过滤 92 行，剩余 9,900 行。按主键和版本确定保留行后有 9,850 个键，其中 1,200 个命中已有目标。若无并发变化、删除或额外过滤，预计净新增为 8,650 行。验证应比较受影响键集和字段值，不能要求目标净增 10,000 行。

- 按单元和目标记录读入、转换、过滤、隔离、去重、候选写入、已提交与未知值。聚合、连接和条件分流允许改变基数或产生重叠，分别定义期望集。
- 核对使用相同窗口或快照，明确源端精确 COUNT 的成本。无法复现相同数据时标记核对范围与限制。
- 对同键多个版本明确排序与平局规则。无法确定顺序的冲突应报告，不依赖任意去重顺序。

## 脏数据

默认 FAIL。显式 SKIP 统计并跳过。REDIRECT 需要可写隔离目标，保存 Job、Run、Task、来源、字段、规则、归类和经允许的脱敏样本。隔离失败不得静默丢弃记录。网络、连接、权限、存储和事务异常均属于任务错误。

建议阈值定义为任一启用上限被超过即失败。比例以本次进入该校验阶段的有效尝试输入记录为分母，空输入单独报告。数量可提前触发，最终比例必须在发布前判断。重试、推测执行和隔离重放按稳定身份去重。若目标不支持发布前隔离，预检需说明无法兑现失败保护并拒绝强保证。

## 事件和运行报告

事件包括 JOB_STARTED、TASK_STARTED、SOURCE_READ_STARTED、SCHEMA_CHANGED、SINK_WRITE_STARTED、DATA_VALIDATED、COMMIT_COMPLETED、CHECKPOINT_SAVED、TASK_SUCCEEDED 或 TASK_FAILED、JOB_COMPLETED。按执行实际阶段发送。例如无状态任务不伪造位点事件。建议以事件 ID、目标标识和单元内序号支持订阅去重。

下例为设计中的部分成功报告摘要。源端 9,900 行通过转换，两个必要目标共用同一输入。

```json
{
  "jobId": "orders_fanout",
  "runId": "run_042",
  "taskId": "crm.orders",
  "attempt": 1,
  "status": "PARTIAL_SUCCESS",
  "metrics": {"sourceRows": 10000, "dirtyRows": 8, "filteredRows": 92},
  "targets": [
    {"id": "lake", "status": "COMMITTED", "committedRows": 9900},
    {"id": "warehouse", "status": "UNCERTAIN", "committedRows": null}
  ],
  "checkpointAdvanced": false,
  "nextAction": "VERIFY_TARGET_COMMIT"
}
```

Listener SPI 输出结构化日志，可接平台和 Prometheus。指标分为数据量、吞吐耗时、位点与进度、失败重试、Spark 资源五类。Spark Task 记录用于诊断，准确写入数以目标提交凭证或可靠核对为准。未知数值保留 null 并说明来源，不填零。日志和回调不能替代持久化提交记录。

## 血缘

以逻辑数据源、Catalog、库、表和稳定运行身份构造表级边。先记录直接投影，例如 `orders.id → ods.orders.id`。后续从解析后的 Spark LogicalPlan 提取 `amount * 100 AS amount_cent` 的输入字段和表达式，遇到不透明 UDF 时标记字段来源未知，保留表级关系。计划血缘与成功发布的实际血缘分开，按目标提交结果发出，预留 OpenLineage 适配。

下一篇 · [工程重构与模块依赖](12-project-refactoring.md)
