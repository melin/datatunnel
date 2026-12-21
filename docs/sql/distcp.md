# DISTCP 复制

[DataTunnel](../../README.md) › [手册](../README.md) › DISTCP 复制

使用可访问的文件系统 URI，目标为新前缀。先检查源目标不重叠、路径和权限。

## 语法

```text
DISTCP OPTIONS (
    srcPaths = ['源目录'],
    destPath = '目标目录',
    overwrite = false
)
```

## [示例](../../examples/sql/distcp.sql)

<!-- GENERATED:examples/sql/distcp.sql:BEGIN -->
```sql
DISTCP OPTIONS (
    srcPaths = ['hdfs:///demo/orders/'],
    destPath = 's3a://demo-bucket/dt/new-run/',
    overwrite = false
)
```
<!-- GENERATED:examples/sql/distcp.sql:END -->

## 结果与限制

按相对路径和内容核对。复制中断时先比对清单，不要开启覆盖或删除来掩盖差异。

---

[SQL 目录](README.md) · [错误处理](../user-guide/troubleshooting.md)
