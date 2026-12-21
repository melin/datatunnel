---
schemaVersion: '1.0'
id: TR-TEST-005
type: technical
title: 发行证据与合并门禁
domain: TEST
revision: 1
targetVersion: 5.0.0
feature: FEAT-TEST
approvalStatus: REVIEWING
priority: P0
origin: NEW
sources:
- D2R3Q26
- D2R4Q23
- D2R4Q24
- D2R5Q15
- D2R5Q16
- D2R5Q17
- D2R5Q18
- D2R5Q19
- CR-RELEASE-001
components:
- .github/workflows
- dev/release
dependsOn:
- TR-DOC-010
- NFR-PERF-004
---

# TR-TEST-005 · 发行证据与合并门禁

## 范围

- merge-gate 验证发行证据，缺失、跳过、取消、失败均阻断，README 命令变更触发全量。
- D2.1 构建、.2 CLI、.3 Spark、.4 插件、.5 SQL、.6 配置、.7 集群、.8 门禁、.9 文档。
- A 完成 .1/.2/.3 与部分 .6/.8/.9，B 完成 .4/.5/.6，C 收尾 .7/.8/.9。
- 复用 FRS 领域，保留历史记录。
- distribution-decisions.md 逐条追溯。
- A01～18 为 P0，A19/20/22 为 P1，A21 为 P2。
- 三个顺序 PR，均基于上一阶段合并且全绿的最新 master。
- 各阶段本地验证、评审、推送草稿 PR，Spark、候选包与发行证据完整，合并单独授权。

### AC-TR-TEST-005-01 证据完整性

```yaml
required: true
verification: [integration]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 完整证据与错提交、缺项、跳过、取消、失败样本。

**When** 逐一输入汇总检查并修改 README 命令。

**Then** 仅全部匹配的必需矩阵成功，异常逐项可定位，文档命令触发全量。
