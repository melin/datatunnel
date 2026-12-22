# Q2 集成验证（开发工具）

FRS 的 trace 预览受影响范围，不请求外部资源。轻量路径复用 gate.plan。JDBC、S3 和 Log 仅选各自的方向，共享代码、未知路径和空差异选全量。原有 merge-gate 保持独立。预览不产生通过证据。

在受信任的调度端生成上下文。event 为 pull_request、push、schedule、candidate 或 local。paths 为 base...head 完整禁用重命名检测的文件列表。head 是 40 位提交，runId 为本次唯一运行号，attempt 为正整数。artifacts 以 3.5 和 4.1 为键，值为对应发行包 SHA256 小写十六进制摘要。外部组件还要在 images 中按方言锁定 sha256 前缀镜像摘要。上下文不得从运行返回值推断，重试递增 attempt 并保留旧目录。

执行 `python3.11 tools/requirements/integration.py context.json` 生成计划。使用同一受审版本及独立上下文执行 `python3.11 tools/requirements/integration.py context.json --collect reports`。采集方保存每个 caseId.json 的原始字节和独立 index.json 数组（caseId、sha256）。缺项、错配、非成功、超时或清理未确认时退出非零。失败原因仅允许脱敏代码。输出只有 BLOCKED 或 REVIEW_REQUIRED，不能写入正式 EV。摘要用于核对传输和串包，不认证不可信运行者。

local 仅覆盖 H2 文件和 Log。两个方向共享一次传输，不能把方向数当作执行次数。外部隔离、故障命中、调度及提升为强制门禁留到后续切片。
