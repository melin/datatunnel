# EXPORT TABLE 导出

[DataTunnel](../../README.md) › [手册](../README.md) › EXPORT TABLE 导出

Spark 扩展入口。使用已有表或视图，文件扩展名选择 csv、json、txt、xlsx。

## 语法

```text
EXPORT TABLE 表名 TO '目标文件'
```

## [示例](../../examples/sql/file-export.sql)

<!-- GENERATED:examples/sql/file-export.sql:BEGIN -->
```sql
EXPORT TABLE orders TO '/tmp/dt-demo/orders.csv'
```
<!-- GENERATED:examples/sql/file-export.sql:END -->

## 结果与限制

生成对应文件。目标必须隔离，先检查目录和扩展名。未知后缀不能视为导出成功。

---

[SQL 目录](README.md) · [错误处理](../user-guide/troubleshooting.md)
