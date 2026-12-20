# TASK-MIGRATION-002 · TR-MIGRATION-001

实现提交 `d59fd4ef2c29954c23cf494cc80fdba34266e45d`，设计 TDS-MIGRATION-001。

## 预期

按范围核对键集、状态与提交凭证，未知实例不能自动重启。提交可重放脚本和结果差异。复用前置任务的构件，不扩大已批准范围。

## 实测

四份记录均区分未发布与已确认。部分写入、回执缺失、键值变更、上批损坏以及实例未知均冻结。

执行 python3.11 -B dev/release/recovery.py RECORD.sqlite，输入为 TASK-MIGRATION-001 留存的四份数据库。原件只读，故障注入在内存副本，控制表仅一个写入者，未操作生产数据。
