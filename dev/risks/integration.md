# Q2 集成验证（开发工具）

FRS 的 trace 预览受影响范围，不请求外部资源。轻量路径复用 gate.plan。JDBC、S3 和 Log 仅选各自的方向，共享代码、未知路径和空差异选全量。原有 merge-gate 保持独立。预览不产生通过证据。

在受信任的调度端生成上下文。event 为 pull_request、push、schedule、candidate 或 local。paths 为 base...head 完整禁用重命名检测的文件列表。head 是 40 位提交，runId 为本次唯一运行号，attempt 为正整数。artifacts 以 3.5 和 4.1 为键，值为对应发行包 SHA256 小写十六进制摘要。外部组件还要在 images 中按方言锁定 sha256 前缀镜像摘要。上下文不得从运行返回值推断，重试递增 attempt 并保留旧目录。

执行 `python3.11 tools/requirements/integration.py context.json` 生成计划。使用同一受审版本及独立上下文执行 `python3.11 tools/requirements/integration.py context.json --collect reports`。采集方保存每个 caseId.json 的原始字节和独立 index.json 数组（caseId、sha256）。缺项、错配、非成功、超时或清理未确认时退出非零。失败原因仅允许脱敏代码。输出只有 BLOCKED 或 REVIEW_REQUIRED，不能写入正式 EV。摘要用于核对传输和串包，不认证不可信运行者。

local 仅覆盖 H2 文件和 Log。两个方向共享一次传输，不能把方向数当作执行次数。外部隔离、故障命中、调度及提升为强制门禁留到后续切片。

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
