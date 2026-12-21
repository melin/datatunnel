# HDFS 文件复制到 S3

[DataTunnel](../../README.md) › [手册](../README.md) › HDFS 文件复制到 S3

## 准备

准备两个不同子目录，各放一个内容已知的小文件。将 srcPaths 和 destPath 换成本次专用路径。

## [作业文件](../../examples/sql/distcp.sql)

<!-- GENERATED:examples/sql/distcp.sql:BEGIN -->
```sql
DISTCP OPTIONS (
    srcPaths = ['hdfs:///demo/orders/'],
    destPath = 's3a://demo-bucket/dt/new-run/',
    overwrite = false
)
```
<!-- GENERATED:examples/sql/distcp.sql:END -->

## 运行与验收

已解析，外部环境未验证。按[会话配置](../deployment/spark-sql.md)准备依赖，替换示例端点、路径和凭据引用，检查目标隔离后提交单条语句。逐一比对相对路径、字节数和内容。存储端重试后仍需排查残留文件。

核对后只清理本次创建的测试表、临时视图或独占前缀。出现差异先停写并保留现场，按[同步恢复](../user-guide/synchronization.md)处理。

---

[示例目录](README.md) · [部署](../deployment/README.md)
