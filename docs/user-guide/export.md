# 导出查询结果

[DataTunnel](../../README.md) › [手册](../README.md) › 导出查询结果

将小结果注册为同会话的 orders 表或临时视图。确认驱动可访问全新的目标路径。

<!-- GENERATED:examples/sql/file-export.sql:BEGIN -->
```sql
EXPORT TABLE orders TO '/tmp/dt-demo/orders.csv'
```
<!-- GENERATED:examples/sql/file-export.sql:END -->

支持 csv、json、txt、xlsx。先核对字符集、标题与行数。空值和换行要用格式对应的读取器验证。大规模数据优先选文件 Sink。见[导出演练](../examples/file-export.md)。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
