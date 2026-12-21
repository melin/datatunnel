# EXPLAIN 解释

[DataTunnel](../../README.md) › [手册](../README.md) › EXPLAIN 解释

已绑定会话的只读入口，与 VALIDATE 共用检查。CLI 用 explain 配合原始 Job 文件。

## 语法

```text
EXPLAIN DATATUNNEL OPTIONS (...)

SOURCE(...) OPTIONS (...)

SINK(...) OPTIONS (...)
```

## [示例](../../examples/sql/explain.sql)

<!-- GENERATED:examples/sql/explain.sql:BEGIN -->
```sql
EXPLAIN DATATUNNEL OPTIONS (
    jobId = 'orders',
    maxRetries = 0
)

SOURCE('h2') OPTIONS (
    datasource = 'crm',
    tableName = 'orders',
    syncMode = 'FULL',
    columns = ['id', 'amount']
)

SINK('h2') OPTIONS (
    datasource = 'crm',
    tableName = 'orders_stage',
    writeMode = 'APPEND',
    columns = ['id', 'amount']
);
```
<!-- GENERATED:examples/sql/explain.sql:END -->

## 结果与限制

查看 FULL、APPEND 和并行度。连接缺失时先查绑定。这里的计划不提供数据库执行成本。

---

[SQL 目录](README.md) · [错误处理](../user-guide/troubleshooting.md)
