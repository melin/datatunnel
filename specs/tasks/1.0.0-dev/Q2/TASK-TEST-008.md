---
schemaVersion: '1.0'
id: TASK-TEST-008
type: task
title: 隔离并发与取消回收
domain: TEST
revision: 1
targetVersion: 1.0.0-dev
status: DONE
size: M
requirements:
- TR-TEST-006
designs:
- TDS-TEST-004
criteria:
- AC-TR-TEST-006-02
dependsOn:
- TASK-TEST-007
workPackage: Q2.3
milestone: Q2
components:
- dev/risks
- tools/requirements
- .github/workflows
verification:
- integration
completion:
  commit: 0859bece9b8b8f4d709f2de56b935e5cb2ade5c8
  report: specs/reports/1.0.0-dev/Q2/TASK-TEST-008.md
  expected: 同名并发中断仅回收一组，保留另一组
  actual: 四组合均命中等待点，中断退出 143，另一组读写通过，24 份方向记录待审
---

# TASK-TEST-008 · 隔离并发与取消回收

## 交付与验收

隔离 PostgreSQL、MySQL、MinIO，演练同名并发、中断回收和凭据脱敏。
