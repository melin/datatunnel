# TASK-RELEASE-003 · TR-RELEASE-001

实现提交 `61fe756cf794764e2a9b3d62cfc98ab094947800`，设计 TDS-RELEASE-001。

## 预期

比对签发摘要，缺外部依赖时输出明确诊断。提交可重放脚本和结果差异。复用前置任务的构件，不扩大已批准范围。

## 实测

四组通过 HELP、查询、DistCp 和 H2 读写与故障断言，缺外部依赖和混装均拒绝。

按 dev/release/README.md 执行 python3.11 -B dev/release/offline.py BUILD OTHER，复用 TASK-RELEASE-001 的 f82d2e3c 构件与摘要。空 HOME，仅使用安装目录运行库和测试类。未访问生产系统，未测试远程集群。
