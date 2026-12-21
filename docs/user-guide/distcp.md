# 按文件复制

[DataTunnel](../../README.md) › [手册](../README.md) › 按文件复制

DistCp 复制原文件。要改变格式或列，使用 [HDFS → S3](../examples/hdfs-to-s3.md)。

<!-- GENERATED:examples/sql/distcp.sql:BEGIN -->
```sql
DISTCP OPTIONS (
    srcPaths = ['hdfs:///demo/orders/'],
    destPath = 's3a://demo-bucket/dt/new-run/',
    overwrite = false
)
```
<!-- GENERATED:examples/sql/distcp.sql:END -->

先递归列出源相对路径与长度，确认目标前缀为空且不与源嵌套。完成后核对缺失、多余、大小和内容差异。跨存储不能用分段上传 ETag 直接充当文件内容校验。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
