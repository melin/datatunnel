# Connector SQL

[DataTunnel](../../README.md) › [手册](../README.md) › Connector SQL

在启用扩展的 Spark 会话内执行。先按方向查服务，读取后按目标配置写出。

## 语法

```text
DATATUNNEL
SOURCE('服务') OPTIONS (...)

SINK('服务') OPTIONS (...)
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

一行 id 和 amount。使用 `bin/datatunnel sql -f examples/sql/quick-start.sql` 执行单条语句，CLI 不接受将该文件作为 run 的作业定义，服务缺失时查插件清单。

---

[SQL 目录](README.md) · [错误处理](../user-guide/troubleshooting.md)
