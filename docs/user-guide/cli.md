# 本地命令行

[DataTunnel](../../README.md) › [手册](../README.md) › 本地命令行

在[快速开始](../getting-started/quick-start.md)创建的隔离环境中，从展开目录选择一个输入。

单条原生 SQL 或 Connector SQL 文件使用 `bin/datatunnel sql -f examples/sql/quick-start.sql`。作业调度使用以下独立命令。

```bash

"$DT_HOME/bin/datatunnel" validate --sql-file examples/sql/orders.sql --bindings "$WORK/bindings.json"

"$DT_HOME/bin/datatunnel" explain --config examples/json/orders.json --bindings "$WORK/bindings.json"

```

确认列差异为空、目标未写且权限已核实后，才将 explain 改为 run。--config 与 --sql-file 二选一。这三个作业命令只接受 JobSQL 或作业 JSON。安装身份用 version、doctor 检查，插件用 plugins list 检查。

默认使用 JSON。人工检查可用 `bin/datatunnel plugins list --format table`。轻量命令不会创建 Spark 会话。作业通过外置 spark-submit 提交，默认 local[2]。可传入 --master、--deploy-mode client、--name、--queue、--driver-memory、--executor-memory、--executor-cores、--num-executors、--conf、--jars 和 --files。应用入口由启动器选择。集群提交尚待单独验证。

调度器只解析 stdout 的单个 JSON 对象，同时校验[状态与退出码](../reference/error-codes.md)。stderr 留给诊断。输入摘要可用于关联定义，不能作为事务提交证明。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
