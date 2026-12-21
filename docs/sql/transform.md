# TRANSFORM 转换

[DataTunnel](../../README.md) › [手册](../README.md) › TRANSFORM 转换

放在 Source 与 Sink 之间。sourceTempView 与查询中的名称相同，表达式遵循 Spark SQL 语义。

## 语法

```text
TRANSFORM = "SELECT ... FROM 临时视图"
```

## [示例](../../examples/sql/data-transform.sql)

<!-- GENERATED:examples/sql/data-transform.sql:BEGIN -->
```sql
WITH orders AS (
    SELECT
        1 AS id,
        10.20 AS amount
)
DATATUNNEL
SOURCE('spark') OPTIONS (
    tableName = 'orders',
    columns = ['*'],
    sourceTempView = 'raw_orders'
)

TRANSFORM = "SELECT id, amount * 100 AS cents FROM raw_orders"

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/data-transform.sql:END -->

## 结果与限制

cents 为 1020.00。检查视图作用域和别名，禁止拼入不可信 SQL。

---

[SQL 目录](README.md) · [错误处理](../user-guide/troubleshooting.md)
