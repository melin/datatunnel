# TASK-JOB-002 · FR-JOB-002

实现提交 `56aa1fbd23380500717d7f6c8ca6800d6c7c77d6`，设计 TDS-JOB-002。

## 预期

分别由 SQL、JSON、Builder 提交，核对规范化计划与最终键值集合一致。某入口传递类型错误的选项，核对在写入前指出参数路径和要求类型。

## 实测

四组合下 SQL、JSON、Builder 共 12 次真实跨库传输，均读 3 行，目标为 2=10.20、4=3.45、9=0.00。错误类型在写入前指出 options.maxRetries 和整数要求。另通过 H2 等价检查。

运行 ./mvnw -Pspark-X -pl assembly -am verify、pack.py、verify.sh、matrix.py 和 bash dev/spark/check-orders.sh BUNDLE。见 [程序集矩阵](matrix) 与 [调用说明](../../../../sdk/README.md)。本地 Spark 3.5.8 + JDK 11/17、4.1.2 + 17/21，MySQL 8.0 到 PostgreSQL 16。单源单目标 FULL + APPEND，无重试、幂等及多目标承诺，M2 未推送。
