# 本地快速开始

[DataTunnel](../../README.md) › [手册](../README.md) › 本地快速开始

完成[安装](installation.md)并设置 JAVA_HOME、SPARK_HOME 和 DATATUNNEL_HOME 后，在展开目录运行。第一个例子把一行订单写入 Log，不连接外部数据库。

```bash
cd "$DATATUNNEL_HOME"
bin/datatunnel doctor
bin/datatunnel sql -f examples/sql/quick-start.sql
bin/datatunnel sql -f examples/sql/data-transform.sql
```

<!-- GENERATED:examples/sql/quick-start.sql:BEGIN -->
```sql
WITH orders AS (
    SELECT
        1 AS id,
        10.20 AS amount
)
DATATUNNEL
SOURCE('spark') OPTIONS (
    tableName = 'orders',
    columns = ['*']
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/quick-start.sql:END -->

第一个结果含 id 为 1、amount 为 10.20 的一行，第二个把金额转换为 1020.00 分。若缺少扩展，请检查 Spark 版本及插件是否匹配。

## 用 CLI 追加三笔订单

把获授权的 H2 2.3.232 驱动放到 drivers 目录，只保留一个版本。以下命令在新临时目录创建文件数据库，禁止对同一目标重复执行 run。

```bash
export WORK="$(mktemp -d)"
export SPARK_LOCAL_IP=127.0.0.1
export DT_HOME="$DATATUNNEL_HOME"
cd "$DT_HOME"
bin/datatunnel doctor --connector h2 --verbose
sed "s|\${WORK}|$WORK|g" examples/conf/bindings.json > "$WORK/bindings.json"
h2=("$DT_HOME"/drivers/h2-*.jar)
query_orders() {
  "$JAVA_HOME/bin/java" -cp "${h2[0]}" org.h2.tools.Shell \
    -url "jdbc:h2:file:$WORK/orders;DATABASE_TO_LOWER=TRUE" -sql "$1"
}
query_orders "$(cat examples/datasets/h2.sql)"
"$DT_HOME/bin/datatunnel" validate --sql-file examples/sql/orders.sql --bindings "$WORK/bindings.json"
"$DT_HOME/bin/datatunnel" explain --config examples/json/orders.json --bindings "$WORK/bindings.json"
"$DT_HOME/bin/datatunnel" run --config examples/json/orders.json --bindings "$WORK/bindings.json"
query_orders "SELECT id, amount FROM orders_stage ORDER BY id"
```

预期 validate 与 explain 不写数据。run 成功后应得到 (2,10.20)、(4,3.45)、(9,0.00)。对照[订单数据](../../examples/datasets/orders.csv)。停止进程后只清理本次 WORK 目录。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
