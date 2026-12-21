# 本地快速开始

[DataTunnel](../../README.md) › [手册](../README.md) › 本地快速开始

在仓库根使用[构建](build.md)产生的 OUT 和 JDK 17。无需启动外部服务。

```bash
bash dev/docs/run.sh "$OUT/3.5/bundle"
```

脚本用临时 Spark 会话解析示例并只执行两个内置小查询。第一条从一行订单读取金额。

<!-- GENERATED:examples/sql/quick-start.sql:BEGIN -->
```sql
WITH orders AS (SELECT 1 AS id, 10.20 AS amount)
DATATUNNEL SOURCE('spark') OPTIONS(tableName='orders',columns=['*'])
SINK('log') OPTIONS(numRows=10)
```
<!-- GENERATED:examples/sql/quick-start.sql:END -->

输出应含 `quick-start |id|amount||1|10.20|` 和 `data-transform |id|cents||1|1020.00|`。若缺少扩展，请核对同一条线的 bundle 及 JAVA_HOME。

## 用 CLI 追加三笔订单

完成[安装](installation.md)后运行。以下命令在新临时目录创建文件数据库，路径替换由调用脚本完成。不要在同一目标上重复 run。

```bash
export WORK="$(mktemp -d)"
export SPARK_LOCAL_IP=127.0.0.1
unset SPARK_HOME
sed "s|\${WORK}|$WORK|g" examples/conf/bindings.json > "$WORK/bindings.json"
h2=("$DT_HOME"/spark/h2-*.jar)
query() {
  "$JAVA_HOME/bin/java" -cp "${h2[0]}" org.h2.tools.Shell \
    -url "jdbc:h2:file:$WORK/orders;DATABASE_TO_LOWER=TRUE" -sql "$1"
}
query "$(cat examples/datasets/h2.sql)"
"$DT_HOME/bin/datatunnel" validate --sql-file examples/sql/orders.sql --bindings "$WORK/bindings.json"
"$DT_HOME/bin/datatunnel" explain --config examples/json/orders.json --bindings "$WORK/bindings.json"
"$DT_HOME/bin/datatunnel" run --config examples/json/orders.json --bindings "$WORK/bindings.json"
query "SELECT id,amount FROM orders_stage ORDER BY id"
```

预期 validate 与 explain 不写数据。run 成功后应得到 (2,10.20)、(4,3.45)、(9,0.00)。对照[订单数据](../../examples/datasets/orders.csv)。停止进程后只清理本次 WORK 目录。要自动演练 SQL 与 JSON 两种写入、主键冲突和源表缺失，可在仓库根执行 `python3.11 -B dev/cli/check.py "$DT_HOME"`，测试会另建并回收隔离数据库。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
