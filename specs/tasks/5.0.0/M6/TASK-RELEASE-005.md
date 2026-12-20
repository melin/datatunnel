---
schemaVersion: '1.0'
id: TASK-RELEASE-005
type: task
title: GitHub Actions 候选发行物构建
domain: RELEASE
revision: 1
targetVersion: 5.0.0
status: IN_PROGRESS
size: M
requirements:
- TR-RELEASE-003
designs:
- TDS-RELEASE-003
criteria:
- AC-TR-RELEASE-003-01
- AC-TR-RELEASE-003-02
dependsOn:
- TASK-RELEASE-003
workPackage: M6.2
milestone: M6
components:
- .github/workflows
- assembly
verification:
- end-to-end
---

# TASK-RELEASE-005 · GitHub Actions 候选发行物构建

## 交付

实现 手动触发候选构建 并提供可重放测试。workflow_dispatch 固定提交，两个隔离作业独立构建。汇总作业核对矩阵、SHA-256、SDK 一致性与许可后上传 Actions artifact。权限仅 contents read，禁止推送 Maven、签发 GA 或写入 Release。

## 验收

上传带提交标识的 Runtime、独立 ZIP、SDK、摘要、许可和构建报告供下载。另需任一构建失败、摘要不符或混入跨线依赖，确认阻止候选集合通过，保留诊断，不创建标签或发布 Release。保存摘要与脱敏输出。
