# 隔离订单样本

[orders](orders.csv) 三行金额共 13.65。[order_items](order_items.csv) 的 order_id 关联订单，product_id 关联 [products](products.csv)。[customers](customers.csv) 用于检查中文和空名称，[payments](payments.csv) 包含 UTC 时间和空值。UTF-8、首行列名，空字段在导入时显式按 NULL 处理，金额使用 DECIMAL(12,2)。

[H2 初始化](h2.sql) 只在新数据库执行，详见[快速开始](https://melin.github.io/datatunnel-website/main/getting-started/quick-start.html)。
