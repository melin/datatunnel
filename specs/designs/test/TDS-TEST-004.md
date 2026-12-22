---
schemaVersion: '1.0'
id: TDS-TEST-004
type: design
title: 隔离集成验证与结果追溯
domain: TEST
revision: 2
targetVersion: 1.0.0-dev
status: APPROVED
requirements:
- TR-TEST-006
references: [docs/planning/q2-integration-review.md, docs/planning/13-testing-and-release.md]
---

# TDS-TEST-004 · 隔离集成验证与结果追溯

## 现状和边界

复用 .github/workflows/frs.yml 的 trace → 并行构建 → merge-gate，dev/spark/build.sh 和 verify.sh 提供匹配运行时，dev/risks/run.sh 已有真实故障样本。接入后集成验证消费同一次构建输出。测试进程使用外部独立客户端建表和回读，防止同一个转换错误在两端抵消。先提交报告再审核 EV，禁止 PR 任务回写主干。

## 场景与流程

场景清单按 caseId、FRS/AC/TC 及修订、method、line、JDK、Scala、connector、direction、driver、protocol、entry、seed、imageDigest、timeout、faultPoint 组成。每次输出额外绑定 head SHA、artifactDigest、runId、attempt、开始结束时间、资源清单、原始报告及摘要。预期集合来自受审清单，不能从成功产物反推。

| AC 后缀 | 入口 | 判定 |
|---|---|---|
| 01 | plan(base, head, event) | 延用 gate.py 对规划文档的唯一例外。其他 PR 保留全量旧门禁，新增受影响方向和共享依赖，未知路径、清单和测试代码变更选全部首批用例。 |
| 02 | provision → seed → run → verify → cleanup | runner 临时目录、动态环回端口、每次独立网络。资源键包含仓库、运行、尝试、矩阵和随机后缀。只操作带相符所有权标签的对象，取消由 always 清理和有时限的后台清理兜底。清理失败单列失败。 |
| 03 | compare(expected, actual, schema) | 固定种子含 0、1、分片边界前后、10000 行，主键和重复行分开。独立生成期望值，按主键和完整行统计频数，分桶只用于降低内存，桶内外排逐行比较，禁止仅用 count、sum 或摘要。 |
| 04 | inject(point) → reconcile | 首分片提交后约束失败，提交前断连，提交后回执丢失。故障必须命中，超时不能代替命中。核对目标行集、视图、约束及写入尝试次数，未知提交锁住重放并输出人工核对项。 |
| 05 | collect(plan, records) | 逐组合严格匹配，拒绝重复、空集、跨 attempt 拼接和旧证据。重跑保留原始失败和显式继承关系。仅全成功且清理完成可产生通过候选。 |

类型按 schema 编码类型标记、空值标志和长度，区分空串、NULL、二进制及文本。Decimal 按声明精度无损归一，有时区时间按 UTC 微秒，无时区保留本地字段。无法无损表示即失败。重复键不被覆盖。差异输出桶号、列名和计数，原始值仅限临时合成数据。

## 调度、授权与回退

PR 运行静态检查、单测、双线核心和已批准的无凭据集成子集。按 CR-TEST-001，完整矩阵仅在 master 手动发起候选验证，包含全部故障及组合。性能使用独立资源基线。调度批次与 specs/governance/evidence.md 中 E0～E5 证据等级分开，实际 method 决定证据，不由触发方式推定。Log 只写，S3、MinIO、OSS 各自验证，Kafka 仅普通消息。

不可信 PR 禁用外部凭据、宿主机服务及特权容器。仅托管临时 runner 和合成数据，外部验证经受保护环境和明确许可。结果只含凭据引用。缺资源记 BLOCKED，未运行记 NOT_RUN，超时、故障断言失败和清理失败均不能通过。漏项不得绕过原门禁。先观察差异，审批后接入强制汇总。故障回退经独立 PR 还原新增调度，保留旧检查、失败记录和未验证范围。
