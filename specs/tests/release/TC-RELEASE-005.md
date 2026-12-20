---
schemaVersion: '1.0'
id: TC-RELEASE-005
type: test
title: GitHub Actions 候选发行物构建
domain: RELEASE
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-RELEASE-003-01
- AC-TR-RELEASE-003-02
method: end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
---

# TC-RELEASE-005 · GitHub Actions 候选发行物构建

## 准备

指定同一提交的两套运行包和 SDK。记录构件、提交、Spark 和 JDK 身份。

## 执行与断言

1. 执行 手动触发候选构建，确认上传带提交标识的 Runtime、独立 ZIP、SDK、摘要、许可和构建报告供下载。
2. 分别任一构建失败、摘要不符或混入跨线依赖，确认阻止候选集合通过，保留诊断，不创建标签或发布 Release。
3. 归档两个场景各自的退出状态、脱敏日志和清单差异，恢复副本。
