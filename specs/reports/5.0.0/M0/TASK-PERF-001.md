# TASK-PERF-001 · NFR-PERF-001

实现提交 `e72497c931fe353a72b9e984214bcda020961e23`，设计 TDS-PERF-001、TDS-TEST-001。

## 预期

行集精确一致，记录资源与冷热轮次，持续超过 10% 回退要求调查。

## 实测

两个 JDK 各 8 轮，百万行窄表、倾斜宽表每轮错误行数为 0。每次运行记录 8 条聚合执行，数据库峰值均为 4 个连接。四项单测通过。用 JDK 17 窄表实测行速除以 0.89 模拟历史值，触发 INVESTIGATE，退出码 2。

按 [基准说明](../../../../benchmarks/README.md) 运行 `bash benchmarks/run.sh OUT`、`python3.11 benchmarks/report.py OUT` 和 `python3.11 -B -m unittest discover benchmarks`。macOS arm64，Spark 3.5.8，PostgreSQL 16，使用 M0.3 的本地构建包 SHA-256 `402d54afdb76c6966eb51ec1a30c373164a2453cd7287b9107eaca5ec93c3889`。见 [JDK 11](m04/jdk11.json)、[JDK 17](m04/jdk17.json) 和同目录 results 原始记录。

首轮为查询首次执行，未强制清理系统缓存。没有可比历史版本，不计算提升。覆盖结果不表示中断安全。Spark 4.1 组合在 M0.4 时为 NOT_RUN，待 M1 构件验证。
