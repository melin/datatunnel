# TASK-SQL-005 · 同会话执行脚本并保留首错前结果

需求 FR-SQL-006，设计 TDS-SQL-004，验收 AC-FR-SQL-006-01。

实现提交 f2601563b0688c608a287f5cd15f71377428cb1e

预期脚本共享会话，四种展示与 quiet 不改变执行，首错停且保留前序结果。

Spark 3.5.8/JDK 11、17 和 4.1.2/JDK 17、21 的本地脚本均保留前序 Parquet 与 12345，报告第 3 条第 3 行失败，无尾部写入。

执行 ./mvnw -o -pl cli,core -am -Pspark-3.5 package、bash dev/distribution/sql-check.sh <bin/datatunnel>（本地增量包）。临时视图保留 a;b，CSV 引号、vertical 截断与 quiet 符合预期。激活 Hive 的 3.5/JDK 11 与 4.1/JDK 17 quick-start.sql 仍显示 1 和 10.20。评审覆盖转义、嵌套注释、原生委托、退出码、诊断位置及文档样例。

未回放真实集群 DistCp、外部 Export 或多机故障。展示结果不代表写入审计，无跨语句事务。
