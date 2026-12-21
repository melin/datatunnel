# 文件导出

[DataTunnel](../../README.md) › [手册](../README.md) › 文件导出

## 准备

在同一个 Spark 会话将三笔订单注册为 orders，改用空的临时目录下的 orders.csv。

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

## [作业文件](../../examples/sql/file-export.sql)

<!-- GENERATED:examples/sql/file-export.sql:BEGIN -->
```sql
EXPORT TABLE orders TO '/tmp/dt-demo/orders.csv'
```
<!-- GENERATED:examples/sql/file-export.sql:END -->

## 运行与验收

已解析，外部环境未验证。按[会话配置](../deployment/spark-sql.md)准备依赖，替换示例端点、路径和凭据引用，检查目标隔离后提交单条语句。用 CSV 读取器回读，检查列名、三行金额和业务键。只清理该文件。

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
