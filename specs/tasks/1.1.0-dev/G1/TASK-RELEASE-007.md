---
schemaVersion: '1.0'
id: TASK-RELEASE-007
type: task
title: 版本支持与构件推广
domain: RELEASE
revision: 1
targetVersion: 1.1.0-dev
status: DONE
size: M
requirements:
- TR-RELEASE-005
designs:
- TDS-RELEASE-005
criteria:
- AC-TR-RELEASE-005-01
dependsOn: []
workPackage: G1.1
milestone: G1
components:
- tools/requirements
verification:
- unit
completion:
  commit: a2ac5d4fc5e478fef1a3380c33c9562e512c3759
  report: specs/reports/governance/TASK-RELEASE-007.md
  expected: 按大版本区分活跃、维护、安全和停止支持，GA 与候选绑定同一提交和双线构件摘要
  actual: 支持周期与双线锁测试通过，缺线、错误摘要、提交变化及 SNAPSHOT 被拒绝。
---

# TASK-RELEASE-007 · 版本支持与构件推广

## 交付

校验两套 collect 锁、运行版本及发布目标。仅校验，不发布。历史 3.x 与旧主干归档不新增承诺，验证失败另建候选。

## 验收

按大版本区分活跃、维护、安全和停止支持，GA 与候选绑定同一提交和双线构件摘要。拒绝 SNAPSHOT、缺失版本线、摘要或提交改变的推广。保留测试报告，远程操作单独核验。
