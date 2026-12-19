# TASK-TEST-002 · TR-TEST-002

实现提交 `e72497c931fe353a72b9e984214bcda020961e23`，设计 TDS-PERF-001。

## 预期

输出文件与源清单一致，缺文件拒绝，覆盖后仅保留新键。

## 实测

两次 DistCp 的 32 个相对路径和 SHA-256 一致，删除一份后均拒绝。隔离目标主键由 1～10000 换为 10001～30000，排序摘要一致。

按 [基准说明](../../../../benchmarks/README.md) 运行 `bash benchmarks/run.sh OUT`、`python3.11 benchmarks/report.py OUT` 和 `python3.11 -B -m unittest discover benchmarks`。macOS arm64，Spark 3.5.8，PostgreSQL 16，使用 M0.3 的本地构建包 SHA-256 `402d54afdb76c6966eb51ec1a30c373164a2453cd7287b9107eaca5ec93c3889`。见 [JDK 11](m04/jdk11.json)、[JDK 17](m04/jdk17.json) 和同目录 results 原始记录。

首轮为查询首次执行，未强制清理系统缓存。没有可比历史版本，不计算提升。覆盖结果不表示中断安全。Spark 4.1 组合在 M0.4 时为 NOT_RUN，待 M1 构件验证。
