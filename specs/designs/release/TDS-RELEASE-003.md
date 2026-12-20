---
schemaVersion: '1.0'
id: TDS-RELEASE-003
type: design
title: GitHub Actions 候选发行物构建
domain: RELEASE
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- TR-RELEASE-003
references:
- docs/planning/16-decision-records.md
- docs/planning/13-testing-and-release.md
---

# TDS-RELEASE-003 · GitHub Actions 候选发行物构建

## 接口和前置条件

手动触发候选构建 依赖 TR-RELEASE-001。Spark 3.5 / Scala 2.12 和 Spark 4.1 / Scala 2.13 分开核对，不共用运行库。

## 实现与失败处理

workflow_dispatch 固定提交，两个隔离作业独立构建。汇总作业核对矩阵、SHA-256、SDK 一致性与许可后上传 Actions artifact。权限仅 contents read，禁止推送 Maven、签发 GA 或写入 Release。

## 验证

- AC-TR-RELEASE-003-01 以指定同一提交的两套运行包和 SDK为输入，核对以下结果。上传带提交标识的 Runtime、独立 ZIP、SDK、摘要、许可和构建报告供下载。
- AC-TR-RELEASE-003-02 在隔离副本中任一构建失败、摘要不符或混入跨线依赖，确认阻止候选集合通过，保留诊断，不创建标签或发布 Release。恢复原副本后复跑正常路径。
