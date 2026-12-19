# 09 · 同步模式、整库与 Schema

[规划首页](README.md) · [决策索引](16-decision-records.md) · 已确认规划，非当前发行说明

## 三个独立选择

| 选择 | 取值 | 预检问题 |
|---|---|---|
| 读什么 | FULL、INCREMENTAL、SNAPSHOT | 全量范围、稳定增量边界或快照版本是否可取得？ |
| 写成什么结果 | APPEND、OVERWRITE、SAFE_OVERWRITE、UPSERT | 是否允许重复、是否需要唯一键、是否要求保留旧表？ |
| 用哪种实现 | AUTO、JDBC_BATCH、BULK_LOAD、STAGING_MERGE、NATIVE_WRITER | 所选实现能否维持目标语义与恢复要求？ |

SNAPSHOT 读取指定版本，SNAPSHOT_ID 增量读取版本之间受支持的变化。快照差异未必能还原更新或物理删除。连接器应明确可处理的提交类型、过期快照和重写文件行为。数据库日志 CDC、CDC 事件解析和快照转 CDC 均排除。

## 增量窗口示例（5.1）

```sql
DATATUNNEL OPTIONS (jobId = 'crm_orders_inc', checkpointEnabled = true)
SOURCE('mysql') OPTIONS (
    datasource = 'crm', tableName = 'orders',
    syncMode = 'INCREMENTAL', watermarkColumn = 'update_time',
    lookback = '10m', primaryKey = ['id']
)
SINK('paimon') OPTIONS (
    tableName = 'ods.orders', writeMode = 'UPSERT', primaryKey = ['id']
);
```

假设上次已提交的排他上界为 10:00，本次锁定源端可用上界 11:00，回溯十分钟。本次读取 `[09:50, 11:00)`，11:00 整的记录留给下一个窗口。成功后保存 11:00，失败保留 10:00，恢复仍使用原 11:00。窗口必须约定时区、数据库精度和 NULL 处理。回溯区间存在重复，要求按键幂等且防止旧版本覆盖新版本。

| 策略 | 边界及注意事项 |
|---|---|
| TIMESTAMP | 固定上下界，不能把本次实际读到的最大值直接当成所有事务均已可见的证明。超过回溯期的迟到数据由补数和对账处理 |
| AUTO_INCREMENT | 固定最大可见 ID 并使用明确开闭区间，例如 `(lastId, highId]`。分配顺序可能不同于提交顺序，需验证适用性 |
| COMPOSITE | 以时间与稳定唯一键排序，分页条件使用同一字典序，时间相同的记录不得漏读 |
| PARTITION | 固定已完成分区清单，补写通过明确的重刷策略处理 |
| SNAPSHOT_ID | 验证起止版本、可读性及变更类型。历史过期时停止并制定重建方案 |
| CUSTOM | 外部调度明确给出窗口和条件，默认不修改托管位点 |

首跑要求可解释的起点，例如显式初始值或完成核对的初始化结果。空窗口仅在边界可信且全部必要操作成功时推进。严格可复现要求共享快照或可靠物化，固定谓词本身不能冻结数据。

## 整库模型（5.2）

```sql
DATATUNNEL DATABASE
SOURCE('mysql') OPTIONS (
    datasource = 'crm', database = 'business',
    includeTables = ['.*'], excludeTables = ['tmp_.*', 'bak_.*']
)
SINK('paimon') OPTIONS (
    catalog = 'lakehouse', database = 'ods', tablePrefix = 'crm_',
    autoCreateTable = true, schemaEvolution = true
);
```

1. 批量发现表，先选取再排除，冻结本次表清单。新增表在后续发现周期进入。多个源映射到同一目标时预检失败。
2. 映射 `business.orders → ods.crm_orders`。按表计算 Schema 差异、分片、读取策略和目标能力。按位置合并的旧多表任务仍走原路径。
3. 每张表独立提交、更新位点。跨表一致性只有在可共享同一快照时才开放。不兼容表单独失败，其余按失败策略运行。
4. 新表初始化独立记录。发现源表消失时保留目标和状态，报告差异。禁止将源端过滤错误误判成删除请求。

## Schema 与删除

逻辑 Schema 保存原始类型、精度、长度、可空性、时区语义、字段顺序、注释和键。无符号整数、未指定精度的 NUMBER、JSON、超精度 Decimal 必须有明确映射或报错，禁止静默截断。

| 变更 | 默认策略 |
|---|---|
| 新表 | 仅开启自动建表且通过方言检查后创建 |
| 新增可空列、长度或精度扩大 | 明确开启演进且目标兼容时执行，发布前复核 Schema 版本 |
| 收窄、非空约束、主键变化 | 阻止并报告影响，显式迁移后重试 |
| 改名或删除列 | 改名需显式映射，保留目标旧列，禁止猜测改名 |
| 删除源行 | 可按逻辑标记同步，或周期性安全重建。主键对账为可选高级能力 |

物理删除需显式开启、定义受影响范围和比例上限。源端不完整、权限变化、目标基数无法核实或阈值超限时拒绝执行。历史补数禁止据局部数据推断全表缺失键。

## 安全发布与保障等级

SAFE_OVERWRITE 在隔离暂存中写入、核对、复检目标版本、原子发布，最后清理旧版本。JDBC 验证事务或重命名是否保留视图、外键、权限、索引及表身份。湖表优先原生提交。文件系统验证原子操作边界；对象存储的版本目录加指针仅适用于所有读者都遵循该指针的场景。不满足则明确拒绝。

| 最低保证 | 判定依据 |
|---|---|
| AT_MOST_ONCE | 允许丢失，结果未知不自动重放，只能明确选择 |
| AT_LEAST_ONCE | 常规交付目标，重试可能重复，需披露重复处理责任 |
| EFFECTIVELY_ONCE | 同一输入重放后目标最终状态等价，验证幂等键、确定性表达式与版本顺序 |
| EXACTLY_ONCE | 在声明的输入、提交和恢复边界内有可验证的唯一提交协议，故障注入通过才可声明 |

原子切换只能证明目标可见性的切换边界。单独拥有 checkpoint、主键或事务均不足以承诺端到端一次提交。

下一篇 · [性能规划与资源控制](10-performance.md)
