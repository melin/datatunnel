# 本地命令行

[DataTunnel](../../README.md) › [手册](../README.md) › 本地命令行

在[快速开始](../getting-started/quick-start.md)创建的隔离环境中，从展开目录选择一个输入。

## SQL 脚本

```bash
bin/datatunnel sql -f examples/sql/session.sql
bin/datatunnel sql -e "SELECT 42 AS answer" --format json
```

<!-- GENERATED:examples/sql/session.sql:BEGIN -->
```sql
CREATE TEMPORARY VIEW demo AS
SELECT
    'one;two' AS label,
    42 AS answer;

-- Semicolons here do not split the script ;
SELECT
    label,
    answer
FROM demo;
```
<!-- GENERATED:examples/sql/session.sql:END -->


一个脚本共享同一个 Spark 会话。分号分隔语句，引号和注释内的分号保留。示例先创建临时视图，再查询得到 one;two 和 42。原生 SQL 由 Spark 执行，也可使用 Connector SQL、DistCp 和 Export。首错停止，标准错误给出语句序号和起始行号，已完成的写入不会回滚。重跑前先核对目标数据。

默认 table，每条查询最多显示 100 行，每个字段显示 50 个字符。用 --limit 调整行数，--truncate 0 关闭截断。--format 可选 table、json、csv、vertical。JSON 以数组返回各语句展示行，非空值以字符串表示。--quiet 关闭结果展示，保留失败诊断和退出码。展示选项不改变写入行数。

## 交互终端

在 TTY 中运行 `bin/datatunnel sql`，输入多行 SQL，最后一行以分号结尾。按 Tab 补全关键字、连接器名称和常用参数。脚本和重定向场景使用 -f 或 -e，不显示交互横幅。

输入 HELP 查看命令，SHOW CONNECTORS 查看名称，CLEAR 清屏，HISTORY 查看已过滤的历史。执行 `SOURCE examples/sql/session.sql` 可在当前会话中运行文件。文件内只执行 SQL，不递归处理终端命令。输入 EXIT、QUIT 或按 Ctrl+D 离开。

编辑时 Ctrl+C 丢弃当前输入。执行时 Ctrl+C 请求取消当前 Spark 作业组，取消不会撤销已完成的写入。请核对写入结果。

默认只保留内存历史。使用 `bin/datatunnel sql --history` 时，退出时将最近 1000 条符合规则的历史保存到 ~/.datatunnel/history。含敏感键、引号、注释和多行输入等内容不保存。请勿直接输入凭据。

## 作业调度

作业调度使用以下独立命令。

```bash

"$DT_HOME/bin/datatunnel" validate --sql-file examples/sql/orders.sql --bindings "$WORK/bindings.json"

"$DT_HOME/bin/datatunnel" explain --config examples/json/orders.json --bindings "$WORK/bindings.json"

```

确认列差异为空、目标未写且权限已核实后，才将 explain 改为 run。--config 与 --sql-file 二选一。这三个作业命令只接受 JobSQL 或作业 JSON。安装身份用 version、doctor 检查，插件用 plugins list 检查。

默认使用 JSON。人工检查可用 `bin/datatunnel plugins list --format table`。轻量命令不会创建 Spark 会话。作业通过外置 spark-submit 提交，默认 local[2]。可传入 --master、--deploy-mode client、--name、--queue、--driver-memory、--executor-memory、--executor-cores、--num-executors、--conf、--jars 和 --files。应用入口由启动器选择。集群提交尚待单独验证。

调度器只解析 stdout 的单个 JSON 对象，同时校验[状态与退出码](../reference/error-codes.md)。stderr 留给诊断。输入摘要可用于关联定义，不能作为事务提交证明。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
