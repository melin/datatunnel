# 原生 Spark SQL

[DataTunnel](../../README.md) › [手册](../README.md) › 原生 Spark SQL

普通 SELECT 交给原生 Spark 解析器。先执行 SELECT 42，随后把下面的扩展命令单独提交。

## 语法

```text
SELECT 表达式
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

前者返回 42，后者在 Log 输出一行。若普通查询成功而扩展失败，核对会话创建前的 spark.sql.extensions。

---

[SQL 目录](README.md) · [错误处理](../user-guide/troubleshooting.md)
