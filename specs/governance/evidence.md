# 验收证据与有效期

E0 源码审查对应 review，E1 构建对应 build，E2 单元测试对应 unit，E3 真实组件集成对应 integration，E4 端到端对应 end-to-end，E5 故障及性能分别为 fault-injection、benchmark。级别表达证据性质，不能用不同方法替换必要方法。

## 写入步骤

1. 在隔离环境执行 TC，保留输入规模、版本、实际断言、时间、目标差异和原始报告。将候选构件记录到对应 scope.yaml 的 artifacts，按环境登记 gitCommit 与 digest。host 表示静态评审、构建或本地单元环境，使用审核对象或构建清单摘要。
2. 每次执行新建 `specs/evidence/<版本>/EV-<唯一号>.json`。参考 [JSON Schema](../../tools/requirements/schemas/evidence.schema.json)。文件名与 evidenceId 一致。摘要保留环境明细，不保存凭据或实际敏感数据。临时记录放在 evidence/local 下，自动忽略。
3. 执行 `dt-req verify FR-COMMIT-002 --format json`。需求与 TC 修订、AC、执行方法、目标版本、环境、Git 提交与构件摘要必须匹配。全部必要组合和对应有效用例都需要 PASSED。
4. 同用例、同条件选时间最新记录，同一时刻冲突按阻断。SKIPPED、FAILED、NOT_RUN、BLOCKED 均不通过。无匹配结果显示 NOT_RUN。不可删除失败记录来制造通过。
5. Spark 环境键只表达 Spark/JDK 组合，细分数据库、驱动、Scala、协议和方向由用例逐项断言并在 environmentDetails 与 TCK 原始报告记录。组合遗漏不得签署 compatibility。工具不能验证外部报告内容、链接长期可用性或构件实际来源，由发布审查复核。

## 格式示意

下面是虚构的未执行样例，不纳入证据库。

```json
{
  "schemaVersion": "1.0",
  "evidenceId": "EV-example-0001",
  "testCaseId": "TC-COMMIT-001",
  "testRevision": 1,
  "requirements": {"FR-COMMIT-002": 1},
  "criteria": ["AC-FR-COMMIT-002-01"],
  "environment": "spark-3.5-jdk17",
  "environmentDetails": {"database": "example", "spark": "3.5.x", "jdk": "17"},
  "version": "5.0.0",
  "gitCommit": "0000000",
  "artifactDigest": "example-only",
  "method": "fault-injection",
  "result": "NOT_RUN",
  "executedAt": "2026-12-19T00:00:00Z",
  "expected": "原表及依赖保持完整或预检拒绝",
  "actual": "格式示例，未执行",
  "reportPath": "example-only"
}
```

可长期复核的 JSON 摘要和版本清单进入 Git。原始测试日志、Spark Event Log、性能明细保存在 CI Artifact 或受控对象存储，保留期限应覆盖发布追溯期。
