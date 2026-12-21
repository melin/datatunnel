# MySQL → PostgreSQL

[DataTunnel](../../README.md) › [手册](../README.md) › MySQL → PostgreSQL

## 准备

在 MySQL demo 准备源表，在 PostgreSQL 创建 demo 模式与目标表。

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

## [作业文件](../../examples/sql/mysql-to-postgresql.sql)

<!-- GENERATED:examples/sql/mysql-to-postgresql.sql:BEGIN -->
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

SINK('postgresql') OPTIONS (
    jdbcUrl = '${DT_JDBC_URL}',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    databaseName = 'demo',
    tableName = 'orders_stage',
    columns = ['id', 'amount'],
    writeMode = 'APPEND'
)
```
<!-- GENERATED:examples/sql/mysql-to-postgresql.sql:END -->

## 运行与验收

已解析，外部环境未验证。按[会话配置](../deployment/spark-sql.md)准备依赖，替换示例端点、路径和凭据引用，检查目标隔离后提交单条语句。两端 DT_JDBC_URL、用户与密码必须按方向分别替换，禁止全局替换为同一连接。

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
