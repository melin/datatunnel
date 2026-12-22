# TASK-TEST-010 夜间与候选验证演练

TR-TEST-006 / TDS-TEST-004 / AC-TR-TEST-006-01、05 / TC-TEST-009、013

实现 afae56e2bf8e13f07379df6ff6616243125f463a。被测标准包 925d9acec77020a5878a4b3455a65f42102794e3。按[开发手册](../../../../dev/risks/integration.md)执行。无业务代码、用户命令、插件语义或网站手册变化，原门禁依赖不变。

## 主机验收

- tools/requirements/ci.sh quality 通过 54 项。对规划、JDBC、共享及未知路径检查选集。以既有测试记录为临时夹具，缺失、重复、错方向、协议、方言、修订、摘要、提交或 attempt 均阻断。取消上游后对完整 64 项再次 collect，返回 BLOCKED，退出非零。
- actionlint 1.7.9 检查 frs.yml 和 integration.yml，bash -n 分别检查 prepare.sh 和 minio.sh，ruff 检查 batch.py、components.py 和 test_batch.py，均通过。已复核上传范围只取测试 JSON，原始 JVM 诊断留在 runner。预算、完整重跑及回退步骤见开发手册。

## 本地真实回放

JDK 17 使用 ./mvnw -o -ntp -B -gs /tmp/dtc/settings.xml -Pspark-LINE -pl assembly -am clean package 分别构建。每条线保留标准包、校验文件、runtime，配套开发机已有的 Spark、H2 与 4.1 的 S3A 依赖。两次演练复用同一对本地构建，分别重新执行测试。Docker linux/arm64，PostgreSQL 16、MySQL 8.0、MinIO 见 TASK-TEST-008。夜间演练用 minio.sh 重新构建并 docker load。没有使用生产端点。

分别设 BATCH=candidate、schedule，RUN_ID=lab24，ATTEMPT=1，REVISION 为上述产品提交。每批独立目录，传入真实 images.json，python3.11 -B batch.py 依次执行 build LINE INPUT、plan、四次 run LINE JDK INPUT reports/LINE-JDK、collect reports。Spark 3.5.8 配 JDK 11/17，4.1.2 配 17/21。

| 本地批次 | 预期与结果 | 单组耗时 | 原始记录与摘要 |
|---|---|---|---|
| 候选串行 | 28 三入口及 Log、24 隔离、12 故障，64 项均待审 | 54.5–66.1 秒 | [原始](candidate-raw.jsonl) / [索引](candidate-index.json) |
| 夜间双并发 | 同范围，64 项均待审，12 个所有权标识按组复核，无残留容器和网络 | 69.9–83.9 秒 | [原始](schedule-raw.jsonl) / [索引](schedule-index.json) |

索引按 caseId 对应 JSONL 的整行字节（含 LF）SHA256。以上耗时不含初次构建与下载。候选演练在增加所有权日志前运行，夜间演练覆盖最终清理逻辑。两份原始结果均经最终收集逻辑核对。未执行默认分支定时触发、远程手动候选或真实云服务验证。网络限流、镜像供应、托管 runner 预算待观察。未产生正式 EV 或发布结论。
