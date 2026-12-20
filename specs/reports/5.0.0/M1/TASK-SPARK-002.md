# TASK-SPARK-002 · TR-SPARK-002

实现提交 `95e3748d85b4ca596097a18866976c8d1f976ca7`，设计 TDS-SPARK-001。

## 预期

两个独立 Catalog 和同名临时视图分别命中，未知限定名失败。

## 实测

四组合通过限定名和临时视图导出验证。alpha、beta、临时视图的 CSV 分别仅含 1、2、3，错误含 missing.PUBLIC.FIXTURE。

bash dev/spark/verify.sh LINE BUNDLE 的 CatalogChecks，H2 测试库，Spark 3.5.8 + 11/17 和 4.1.2 + 17/21。
