---
schemaVersion: '1.0'
id: TASK-RELEASE-002
type: task
title: 版本交付清单
domain: RELEASE
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M6
workPackage: M6.4
requirements:
- TR-RELEASE-002
designs:
- TDS-RELEASE-002
dependsOn:
- TASK-MIGRATION-002
- TASK-CLI-002
criteria:
- AC-TR-RELEASE-002-01
- AC-TR-RELEASE-002-02
components:
- assembly
verification:
- review
completion:
  commit: 8d81b462266695b816d6316cd47bce7fd0c84240
  report: specs/reports/5.0.0/M6/TASK-RELEASE-002.md
  expected: 按声明能力逐项核对构件身份，核对支持范围与已验证组合相同，例外附批准依据。任一核心组合缺失或摘要不匹配，核对发布结论阻断并列出缺口
  actual: 锁定提交与双包清单匹配，四组环境缺失、摘要或提交不符、两份日志变更共 14 项均阻断。正式检查退出 3
---

# TASK-RELEASE-002 · 版本交付清单

## 交付目标

验收候选包。落实版本交付清单，起始检查范围为 `assembly`。汇总兼容、TCK、回归和故障结果，核对发行物摘要、例外和中文文档。

## 实施边界

在隔离环境准备候选包、中文文档、测试证据及兼容矩阵。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。阻断项不清零不得发布，未执行的第三方组合单列。不改变无关通路的兼容语义。

## 验收与交付

1. 按声明能力逐项核对构件身份，核对支持范围与已验证组合相同，例外附批准依据。
2. 任一核心组合缺失或摘要不匹配，核对发布结论阻断并列出缺口。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
