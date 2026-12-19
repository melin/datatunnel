# 10 · 性能规划与资源控制

[规划首页](README.md) · [决策索引](16-decision-records.md) · 已确认规划，非当前发行说明

## 规划顺序

先满足数据范围、读取一致性、写入语义与资源硬上限，再比较吞吐量。5.0 记录基础决策和基线，5.2 增加小表分组，5.3 重点实现自动策略。所有数字均为设计示例。

```mermaid
flowchart LR
    A[用户约束与能力] --> B[筛选正确且可执行的策略]
    B --> C[低成本统计与历史]
    C --> D[分片和表调度]
    D --> E[计算分区与物化]
    E --> F[写入并发和发布]
    F --> G[记录耗时、资源与倾斜]
    G -.下次规划.-> C
```

规划器依次采用用户显式配置、连接器推荐值、自动估算和系统默认值。硬性预算不可覆盖。若显式要求与硬上限冲突，预检说明冲突，允许自动收缩时展示实际值与原因。

## 统计与分片

| 选择 | 适用条件 | 保护措施 |
|---|---|---|
| AUTO / METADATA / HISTORY | 读取目录统计、近期同类窗口指标 | 记录时间、过滤条件和置信度。估算只影响分片，不能截取数据范围 |
| SAMPLE / EXACT / NONE | 受控采样、显式精确统计、禁止统计 | 设置查询预算。大表默认不执行精确 COUNT，统计超时退回保守计划 |
| RANGE / TIME_RANGE | 可比较数值或时间，边界清晰 | 统一单位与时区，分片互斥，NULL 单独覆盖，验证空表与极值 |
| PREDICATE / SINGLE | 用户指定条件或无法安全切分 | 自定义条件需核对覆盖与重叠，无法证明时提示风险或单连接 |
| QUANTILE / HASH | 热点分布、UUID 或稀疏主键 | 分位点去重。哈希可能重复全表扫描，需检查数据库计划 |
| NATIVE_PARTITION / ROWID | 数据库提供物理分区或专用定位 | 方言验证行移动、分区变化和快照约束。先修复 Oracle 上界读取 |

JdbcSplitPlanner 首期支持 AUTO、RANGE、TIME_RANGE、PREDICATE、SINGLE，保留现有 Oracle 能力。不可将分片上下界当成业务过滤谓词。读取测试集需含断层键、重复值、极端倾斜、NULL、同一时间戳多行和越界值。

## 一致性与资源预算

BEST_EFFORT 默认允许不同连接读取时点不同。CONSISTENT_SNAPSHOT 要求共享可复验快照，方言需验证权限、生命周期和重新连接行为。SINGLE_TRANSACTION 限单连接且须确认目标隔离级别能满足要求。每个连接各自开启事务不能证明全局快照。严格要求不满足时拒绝计划。

分片数表示工作单元数量，同时运行数由连接和资源预算约束。示例中 128 个分片可以在 8 个读取连接内分轮完成，计算阶段使用 64 个分区，写入目标限制为 16 个并发。仅在收益足够或目标分布有要求时引入 Shuffle。减少分区可选择 coalesce，扩充分区或重新分布需要评估 repartition。

- 同一数据源的统计查询、表任务、重试和推测副本共享连接许可。总行速、字节速按作业预算分配，不能给每个 Executor 各自一份完整上限。跨 Application 总额由平台协调。
- 设置查询超时、批次、退避与取消回收。优先 FIXED、启动时 AUTO。后续 ADAPTIVE 根据响应时间、吞吐、超时和错误调节未启动分片或连接许可。
- 整库批取元数据，小表尽量单分片并发，超大表独立预算。持续保证小表有可用许可。跨 Application 拆分由平台负责。

## 批量写入与物化

BulkLoadProvider 必须先验证实际语义。现有 [MySQL 实现](../../connectors/jdbc/src/main/scala/com/superior/datatunnel/plugin/jdbc/support/dialect/MySqlDatabaseDialect.scala#L110) 使用 REPLACE，不能自动当作普通 APPEND。PostgreSQL 可验证 [COPY](../../connectors/jdbc/src/main/scala/com/superior/datatunnel/plugin/jdbc/support/PostgreSqlHelper.scala#L134) 到暂存表后事务合并。测试键冲突、触发器、编码、转义、部分失败和重试。专用 OLAP Writer 单独验收。

单次读取默认可不物化。多次复用选择 MEMORY_AND_DISK、DISK_ONLY 或 AUTO。缓存可能丢失，严格多目标一致性或跨重启恢复使用 STAGING 或可重读同一快照。记录暂存身份、行数、校验与引用，在恢复窗口结束后清理。

## 文件发现与输出

1. 首期按 PARTITION、MODIFIED_TIME、MANIFEST 发现，结合完成标记和回溯窗口。FULL_SCAN 用于基线，INVENTORY 后续按存储能力扩展。
2. 用路径、大小、修改时间、版本或可验证校验值构成身份。文件状态从 DISCOVERED 到 PROCESSING，再到 COMMITTED。归档可选，归档失败不得触发已提交文件再次写入。
3. 给定预计压缩后字节数与 targetFileSize，按目标分区向上取整估算文件数，考虑空分区、倾斜及 Bucket。保留旧 fileCount。大小是目标值，无法保证每个文件相等。
4. Paimon 按 Bucket、Iceberg 按分布与原生 Writer 选项优化。后续 Compaction 由原生机制或平台负责。

## 验收数据

相同输入、硬件与保证下比较固定分片和自动策略。同时记录规划 SQL 成本、峰值连接、行速、源端 CPU/IO、长尾、Shuffle、输出文件分布和核对结果。若吞吐提高但超出资源上限或遗漏行，判定失败。详见[基准计划](13-testing-and-release.md)。

下一篇 · [数据质量、指标与血缘](11-quality-and-observability.md)
