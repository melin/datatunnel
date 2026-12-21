# 转换与列映射

[DataTunnel](../../README.md) › [手册](../README.md) › 转换与列映射

在 Source 选项中设置 sourceTempView，再在 TRANSFORM 中使用该视图。给表达式起明确别名。先检查字段次序，再决定目标列。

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

预期 id 为 1、cents 为 1020.00。金额使用十进制，转整数前确认舍入规则。会话临时视图不应作为下一任务的输入。Job SQL 的列名必须逐项一致。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
