# VALIDATE 校验

[DataTunnel](../../README.md) › [手册](../README.md) › VALIDATE 校验

在已绑定的 Spark 会话中执行。CLI 用 validate 搭配原始 Job 文件，文件不加前缀。

## 语法

```text
VALIDATE DATATUNNEL OPTIONS (...)

SOURCE(...) OPTIONS (...)

SINK(...) OPTIONS (...)
```

## [示例](../../examples/sql/validate.sql)

<!-- GENERATED:examples/sql/validate.sql:BEGIN -->
```sql
VALIDATE DATATUNNEL OPTIONS (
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
<!-- GENERATED:examples/sql/validate.sql:END -->

## 结果与限制

读取 JDBC 元数据，不提交写入。检查 columnDifferences 和权限，UNKNOWN 需要另行确认。

---

[SQL 目录](README.md) · [错误处理](../user-guide/troubleshooting.md)
