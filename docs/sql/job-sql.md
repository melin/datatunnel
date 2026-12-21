# Job SQL

[DataTunnel](../../README.md) › [手册](../README.md) › Job SQL

用 CLI 传 --sql-file，或在 Spark 会话绑定连接后执行。jobId 使用字符串，参数名区分大小写。

## 语法

```text
DATATUNNEL OPTIONS (
    jobId = '名称',
    maxRetries = 0
)

SOURCE(...) OPTIONS (...)

SINK(...) OPTIONS (...)
```

## [示例](../../examples/sql/orders.sql)

<!-- GENERATED:examples/sql/orders.sql:BEGIN -->
```sql
DATATUNNEL OPTIONS (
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
<!-- GENERATED:examples/sql/orders.sql:END -->

## 结果与限制

预建目标追加三行。当前执行计划仅允许单 JDBC 目标、FULL、APPEND、AT_LEAST_ONCE 和零自动重试。两端必须使用相同顺序的简单列名。

---

[SQL 目录](README.md) · [错误处理](../user-guide/troubleshooting.md)
