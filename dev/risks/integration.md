# Q2 集成验证（开发工具）

FRS 的 trace 预览受影响范围，不请求外部资源。轻量路径复用 gate.plan。JDBC、S3 和 Log 仅选各自的方向，共享代码、未知路径和空差异选全量。原有 merge-gate 保持独立。预览不产生通过证据。

在受信任的调度端生成上下文。event 为 pull_request、push、schedule、candidate 或 local。paths 为 base...head 完整禁用重命名检测的文件列表。head 是 40 位提交，runId 为本次唯一运行号，attempt 为正整数。artifacts 以 3.5 和 4.1 为键，值为对应发行包 SHA256 小写十六进制摘要。外部组件还要在 images 中按方言锁定 sha256 前缀镜像摘要。上下文不得从运行返回值推断，重试递增 attempt 并保留旧目录。

执行 `python3.11 tools/requirements/integration.py context.json` 生成计划。使用同一受审版本及独立上下文执行 `python3.11 tools/requirements/integration.py context.json --collect reports`。采集方保存每个 caseId.json 的原始字节和独立 index.json 数组（caseId、sha256）。缺项、错配、非成功、超时或清理未确认时退出非零。失败原因仅允许脱敏代码。输出只有 BLOCKED 或 REVIEW_REQUIRED，不能写入正式 EV。摘要用于核对传输和串包，不认证不可信运行者。

local 仅覆盖 H2 文件和 Log。两个方向共享一次传输，不能把方向数当作执行次数。隔离及故障见 [组件回放](components.md)。提升为强制门禁仍需单独审批。

## 三入口回放

使用开发机 Python 3.11（支持 tarfile data 过滤器）、两份可信标准发行包和 dev/distribution/runtime.sh 指定的 H2 2.3.232。用户发行包不依赖测试脚本。先校验两份包的 release.json 指向同一提交，分别计算包摘要，再用独立的本次运行号创建上下文。示例中的 head 指被测发行包的提交，另在验收记录中注明测试代码提交。

```bash
printf '{"event":"local","paths":[],"runId":"%s","attempt":1,"head":"%s","artifacts":{"3.5":"%s","4.1":"%s"}}\n' \
  "$RUN_ID" "$HEAD_SHA" "$SHA35" "$SHA41" >context.json
cell() {
  JAVA_HOME="$1" SPARK_HOME="$2" python3.11 -B dev/risks/replay_entries.py \
    context.json "$3" "$H2_JAR" "run-$4-$5" "$4" "$5"
}
cell "$JDK11" "$SPARK35" "$ARCHIVE35" 3.5 11
cell "$JDK17" "$SPARK35" "$ARCHIVE35" 3.5 17
cell "$JDK17" "$SPARK41" "$ARCHIVE41" 4.1 17
cell "$JDK21" "$SPARK41" "$ARCHIVE41" 4.1 21
python3.11 -B dev/risks/review_local.py context.json run-3.5-11 run-3.5-17 run-4.1-17 run-4.1-21 >review.json
```

每组使用新输出目录，原报告和 index.json 留存，失败 JVM 诊断仅限本机。用全新目录及递增的 attempt 重试整组。先用发行包 quick-start.sql 核对 Log 单行，再通过独立 JDBC 创建 H2 文件、填入同一份数据。Spark SQL、SDK Builder 和实际 bin/datatunnel run 依次执行，按入口独立回读并清空目标。行数只用作补充检查。文件数据和输出报告均来自合成样本。

分桶依据键编码，桶内使用磁盘 SQLite BLOB 索引按完整行统计重数。键或分桶摘要碰撞不能合并不同行。Decimal(18,4) 无损转换为整数，本地时间不带时区，带偏移的时间按 UTC 比较，最大精度为微秒。按键的列值频数仍相等时报告 row-combination。对每份回读副本交换不同键的字段、等量复制删除、遗漏一行。只记录桶、列和计数。该检查不模拟外部数据库提交故障。

## Q2.4 调度与回退

[Integration review](../../.github/workflows/integration.yml) 只读，所有回放使用 GitHub 托管临时 runner。仅限合成数据。无云端凭据和外部服务地址，不发布，不写正式 EV。

| 入口 | 测试范围 | 输入 |
|---|---|---|
| 同仓 PR 的 FRS 全量路径 | 4 组 × 7 项本地三入口与 Log | 使用已通过 distribution 的两份 standard 包，不启用 Docker 服务 |
| master 每天 UTC 18:17（北京时间次日 02:17）或手动选择 schedule | 4 组 ×（7 本地 + 6 隔离 + 3 故障） | 本次提交双线各构建一次 |
| master 手动选择 candidate | 同一完整集合，重新运行 | 归档当前 SHA 的标准候选包与匹配运行类路径，不代表其他构件或正式发布验收 |

PR 仍按原规则选择全量或仅规划文档。新增检查与 merge-gate 独立。外部 PR 不运行新增作业。手动入口在合入默认分支后可用。夜间与手动共用并发组，不主动中断运行中的批次。排队任务被取消时要重新发起完整批次。

每批 prepare 并发上限 2，每条线 60 分钟。plan 上限 30 分钟，replay 每组 30 分钟、最多 2 组同时运行，collect 10 分钟。按作业上限计算最多 280 runner 分钟，不计排队。不得通过跳过场景来满足预算。4.1 的额外 S3A JAR 按 s3a.sha256 校验。PostgreSQL 16 与 MySQL 8.0 解析后按不可变引用拉取，MinIO 只从固定校验和的 Go 模块构建一次。服务和运行输入仅在本次 Actions 中传递，保留 1 天，候选 input 保留 14 天。测试镜像不推送镜像仓库。

### 复核与重跑

1. 下载同一 run 和 attempt 的 review 构件。核对 states.txt 的提交、触发模式、运行号、尝试次数和三个上游状态。必须全部 success。准备失败或取消时可能只有状态或 Actions 日志，缺失记录按未运行处理。检查预期集合、两条线的包摘要、类路径摘要、镜像 ID、组件方向及实际故障点。禁止将候选摘要替换为本地开发包摘要。
2. 在可信的对应提交下，将 TOOL 设为 dev/risks/batch.py 绝对路径。从独立运行记录设置 REVISION、BATCH（pr、schedule 或 candidate）、RUN_ID、ATTEMPT、REPLAY_RESULT，在解压后的 plan 目录执行 `python3.11 -B "$TOOL" collect ../reports`。核对输出 review.json，只有 REVIEW_REQUIRED 可送审。诊断日志留在 runner，报告只上传 JSON。审批前保存候选输入、计划与原始报告，Actions 保留 14 天不能替代正式版本归档。
3. 批次失败先查失败步骤，再查单元报告及资源清理状态。用 Re-run all jobs 重跑整个批次。只重跑失败单元会缺少同一次尝试的前置输入，不能拼接。重跑按 runId 和上一 attempt 关联，旧结果保留。
4. 出现超预算、可靠性问题或错误匹配时保留证据，经独立回退 PR 移除 frs.yml 的 integration-preview 调用和 integration.yml 调度，复跑原有检查。保留底层手动工具、既有 merge-gate 及历史报告。
