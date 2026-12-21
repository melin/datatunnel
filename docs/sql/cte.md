# WITH 公共表表达式

[DataTunnel](../../README.md) › [手册](../README.md) › WITH 公共表表达式

用表名引用同一语句的 CTE。先验证内部 SELECT，再加入扩展命令。

## 语法

```text
WITH 名称 AS (查询)
DATATUNNEL
SOURCE('spark') OPTIONS (...)

SINK(...) OPTIONS (...)
```

## [示例](../../examples/sql/quick-start.sql)

<!-- GENERATED:examples/sql/quick-start.sql:BEGIN -->
```sql
WITH orders AS (
    SELECT
        1 AS id,
        10.20 AS amount
)
DATATUNNEL
SOURCE('spark') OPTIONS (
    tableName = 'orders',
    columns = ['*']
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/quick-start.sql:END -->

## 结果与限制

预期一行。嵌套括号如 CAST(10.20 AS DECIMAL(12,2)) 在当前命令识别中可能报 DATATUNNEL 语法错误。可先创建临时视图。

---

[SQL 目录](README.md) · [错误处理](../user-guide/troubleshooting.md)
