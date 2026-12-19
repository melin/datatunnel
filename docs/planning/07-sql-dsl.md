# 07 · SQL DSL、JobSpec 与开发接口

[规划首页](README.md) · [决策索引](16-decision-records.md) · 已确认规划，非当前发行说明

## 5.0 基础任务

下列三段描述相同的全量任务。示例中的逻辑数据源、字段和目标需由运行环境提供。APPEND 示例使用空的隔离验收表，不能据此推断重跑幂等。

```sql
DATATUNNEL OPTIONS (
    jobId = 'crm_orders_full',
    maxRetries = 0
)
SOURCE('mysql') OPTIONS (
    datasource = 'crm',
    tableName = 'orders',
    syncMode = 'FULL',
    columns = ['id', 'amount']
)
SINK('postgresql') OPTIONS (
    datasource = 'warehouse',
    tableName = 'orders_stage',
    writeMode = 'APPEND',
    columns = ['id', 'amount']
);
```

```json
{
  "specVersion": "1.0",
  "jobId": "crm_orders_full",
  "options": {"maxRetries": 0},
  "source": {
    "type": "mysql",
    "options": {
      "datasource": "crm", "tableName": "orders",
      "syncMode": "FULL", "columns": ["id", "amount"]
    }
  },
  "sinks": [{
    "type": "postgresql",
    "options": {
      "datasource": "warehouse", "tableName": "orders_stage",
      "writeMode": "APPEND", "columns": ["id", "amount"]
    }
  }]
}
```

```java
DataTunnelJobSpec spec = DataTunnelJobSpec.builder()
    .specVersion("1.0")
    .jobId("crm_orders_full")
    .option("maxRetries", 0)
    .source(SourceSpec.of("mysql")
        .option("datasource", "crm").option("tableName", "orders")
        .option("syncMode", "FULL").option("columns", List.of("id", "amount")))
    .sink(SinkSpec.of("postgresql")
        .option("datasource", "warehouse").option("tableName", "orders_stage")
        .option("writeMode", "APPEND").option("columns", List.of("id", "amount")))
    .build();
```

**规范化规则**。SQL 的 jobId 提升到模型顶层。数组保序，数字和布尔值保留类型，单目标也使用 sinks 数组。Job Options 管理超时、重试及通用策略。Source 定义读取范围，Sink 定义写入语义。相同作用域的新语法重复项报错，历史覆盖行为先纳入迁移检查。稳定身份对托管增量和可恢复任务必填。specVersion 独立演进，未知主版本拒绝，以可表达的语义等价作为双向转换验收，不承诺保留注释和格式。

## 解析和兼容

独立 ANTLR4 Grammar 处理 DataTunnel 外层语句。先识别注释、引号和括号边界，保留原始位置。普通语句直接委托 Spark，WITH 前缀必须分辨历史 CTE + DATATUNNEL 与普通 CTE。识别为 DataTunnel 的语法错误应返回行列和预期项，避免二次回退掩盖错误。Spark 负责表达式与查询语义。

| 输入 | 目标行为 |
|---|---|
| 旧 SOURCE / SINK OPTIONS | 数据源别名、properties.*、数组、显式 columns 的位置映射和星号分支保持原意 |
| 字符串 TRANSFORM | 保留 sourceTempView 契约，跳过原自动映射，视图按运行隔离并回收 |
| 历史 HELP、DISTCP、EXPORT | 语法和结果纳入回归，出现数据安全风险时按迁移规则处置 |
| 普通 Spark DDL、DML、CTE | 原样交给原生解析器，保留错误定位 |
| CREATE / ALTER / DROP DATATUNNEL JOB | 不提供持久化作业 DDL，定义与版本由调用方管理 |

## 计划中的高级表达

5.4 的投影示例。新配置按名匹配，显式表达式可改名、转换、设置常量和审计字段。示例沿用既有 SQL 标识符规则。

```sql
DATATUNNEL
SOURCE('mysql') OPTIONS (datasource = 'crm', tableName = 'users')
MAPPING (
    id AS user_id,
    upper(name) AS display_name,
    'CRM' AS source_system
)
SINK('paimon') OPTIONS (tableName = 'ods.users', writeMode = 'APPEND');
```

5.4 的变换和分流示例。以下表示本次输入的两个输出子集。

```sql
DATATUNNEL
SOURCE('mysql') OPTIONS (datasource = 'crm', tableName = 'orders') AS src
TRANSFORM (
    SELECT id, amount, status FROM src WHERE amount IS NOT NULL
)
SINK('paimon') OPTIONS (tableName = 'ods.orders') WHERE amount >= 0
SINK('doris') OPTIONS (datasource = 'olap', tableName = 'large_orders')
WHERE amount >= 10000;
```

每个 WHERE 对变换结果独立判断。金额 12000 同时进入两个目标，负数不进入任何目标。若后续金额下降，不能由过滤条件推断目标删除。需显式清理或安全重建。建议首期拒绝 MAPPING 与 TRANSFORM 同时出现，避免投影顺序含糊。具体限制留待实现评审。

## 参数绑定与平台接口

ParameterResolver SPI 区分 `${param.biz_date}`、`${env.WAREHOUSE_PATH}`、`${conf.default_catalog}`、`${secret.crm.password}`、`${runtime.run_id}`。命名空间决定来源，禁止同名隐式跨域回退。未解析引用报参数路径。区分 Spark 替换阶段，防止同一引用二次展开。条件值采用类型绑定或安全字面量构造，禁止把未经处理的值拼成 SQL。

DataSourceProvider 按逻辑名称提供连接配置，也兼容直接填写参数。持久化模型保存引用，HELP、EXPLAIN、异常和报告均不得回显凭据。运行标识只有执行时可用，离线计划标明未绑定的运行时字段。

## CLI 和辅助命令

```bash
datatunnel validate --config orders.json
datatunnel explain --config orders.json
datatunnel run --sql-file sync.sql
datatunnel run --config orders.json --param biz_date=2026-12-19
```

CLI 复用 SDK 与 spark-submit，无常驻服务。目标支持 Local、YARN、Kubernetes 和 Standalone，逐环境验收。成功返回零，部分成功、运行失败和参数错误返回可区分的非零状态，JSON 报告与日志分离。退出码数值由 SDK 契约测试冻结。

5.0 提供 HELP、连接器描述、VALIDATE 与 EXPLAIN。后续补充表发现、连接测试、`PREVIEW DATATUNNEL ... LIMIT 20`、Schema Diff 和 `resume --run-id`。只读命令不得写目标、修改位点或隐式建表。预览限制行数和超时，尽量源端下推，无法确认的权限或估算标为未知。

下一篇 · [运行时、状态与恢复](08-runtime-design.md)
