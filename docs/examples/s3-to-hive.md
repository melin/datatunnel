# S3 → Hive

[DataTunnel](../../README.md) › [手册](../README.md) › S3 → Hive

## 准备

将订单保存为 Parquet 上传到隔离的 orders 前缀，确认执行节点可以列举。Hive 预建 orders_stage。

使用[订单样本](../../examples/datasets/orders.csv)。关系库建表模板如下，目标表改名 orders_stage 并保持为空。按上面的方言说明调整；Oracle 使用三条独立 INSERT，文件场景可在 Spark 会话中用临时表准备数据。

```sql
CREATE TABLE orders (
    id INT,
    amount DECIMAL(12, 2)
);

INSERT INTO orders VALUES
    (2, 10.20),
    (4, 3.45),
    (9, 0.00);
```

## [作业文件](../../examples/sql/s3-to-hive.sql)

<!-- GENERATED:examples/sql/s3-to-hive.sql:BEGIN -->
```sql
DATATUNNEL
SOURCE('s3') OPTIONS (
    endpoint = '${DT_ENDPOINT}',
    region = '${DT_REGION}',
    accessKey = '${DT_ACCESS_KEY}',
    secretKey = '${DT_SECRET_KEY}',
    sslEnabled = true,
    format = 'PARQUET',
    paths = ['s3a://demo-bucket/demo/orders/']
)

SINK('hive') OPTIONS (
    databaseName = 'demo',
    tableName = 'orders_stage',
    writeMode = 'APPEND'
)
```
<!-- GENERATED:examples/sql/s3-to-hive.sql:END -->

## 运行与验收

已解析，外部环境未验证。按[会话配置](../deployment/spark-sql.md)准备依赖，替换示例端点、路径和凭据引用，检查目标隔离后提交单条语句。比较文件总数及回读记录，排除重复前缀。

回读目标表。对于文件或导出结果，先将其注册为 `orders_stage` 视图。

```sql
SELECT
    COUNT(*) AS row_count,
    COUNT(DISTINCT id) AS unique_ids,
    SUM(amount) AS total_amount
FROM orders_stage;
```

预期共 3 行、3 个不同的订单 ID，金额合计 13.65。再按 `id` 逐行比较。

核对后只清理本次创建的测试表、临时视图或独占前缀。出现差异先停写并保留现场，按[同步恢复](../user-guide/synchronization.md)处理。

---

[示例目录](README.md) · [部署](../deployment/README.md)
