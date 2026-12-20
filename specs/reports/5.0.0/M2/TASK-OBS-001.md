# TASK-OBS-001 · FR-OBS-001

实现提交 `acbb2d9fd0d00e96188fdb8ab0b698c2cd68999a`，设计 TDS-CORE-001。

## 预期

依次收集运行事件和终态，核对每份报告含独立执行标识和可核实的读取指标。目标未返回已提交行数，核对报告明确未知而非伪造零或空成功。

## 实测

四组合独立运行 ID 分别报告 3 和 11，提交量为未知，注入目标失败保留 FAILED 且释放许可。

dev/spark/ReportChecks.java 使用 M1 清单加 SDK 和新类运行。Spark 3.5.8 + JDK 11/17、4.1.2 + 17/21。计数来自同步消费时的 Observation，未验证集群。
