# 参数与绑定

[DataTunnel](../../README.md) › [手册](../README.md) › 参数与绑定

示例中的 crm 是固定连接名。将源 tableName 的值替换为上面的引用，CLI 补充 --param table=orders。按命名空间解析，连接名不得改为动态参数。

## 语法

```text
tableName = '${param.table}'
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

应仍读到三行。未知引用需先补齐。外部 Connector 示例中的 DT_ 占位符由受信宿主准备，解析器不会自动读取这些环境变量。

---

[SQL 目录](README.md) · [错误处理](../user-guide/troubleshooting.md)
