# SOURCE 读取

[DataTunnel](../../README.md) › [手册](../README.md) › SOURCE 读取

在 Connector SQL 中指定已注册读方向。表名、路径或查询按插件选择。columns 控制投影。

## 语法

```text
SOURCE('服务') OPTIONS (键 = 值,...)
```

## [示例](../../examples/sql/mysql/source.sql)

<!-- GENERATED:examples/sql/mysql/source.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('mysql') OPTIONS (
    jdbcUrl = '${DT_JDBC_URL}',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    databaseName = 'demo',
    tableName = 'orders',
    columns = ['id', 'amount']
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/mysql/source.sql:END -->

## 结果与限制

将订单样本送到 Log。外部环境需先替换连接引用，无法读表先查权限和模式。

---

[SQL 目录](README.md) · [错误处理](../user-guide/troubleshooting.md)
