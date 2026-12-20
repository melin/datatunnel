---
schemaVersion: '1.0'
id: TASK-CLI-006
type: task
title: 分环境配置
domain: CLI
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- FR-CLI-005
designs:
- TDS-CLI-005
criteria:
- AC-FR-CLI-005-01
- AC-FR-CLI-005-02
dependsOn:
- TASK-CLI-001
workPackage: M6.1
milestone: M6
components:
- assembly
verification:
- end-to-end
completion:
  commit: 9a84257a2c8c23409cd3570102a4feb958c5c0f0
  report: specs/reports/5.0.0/M6/TASK-CLI-006.md
  expected: 只叠加显式选择的一层，命令行允许覆盖的参数优先，三个命令解析一致。另需指定未知环境、缺少引用或重复键，确认提交前失败，不跨环境回退，不回显敏感值
  actual: 四组各验证 test 合并及显式覆盖，目标只有 42 一行。拒绝重复键、缺少凭据、非法环境和参数化连接选择
---

# TASK-CLI-006 · 分环境配置

## 交付

实现 run / validate / explain --profile 并提供可重放测试。按默认值、公共配置、单个环境、显式参数依次合并，保留键来源。仅允许三种固定环境名，未指定沿用原入口。凭据只解析所选环境引用，不允许参数改写凭据或目标绑定。提交前冻结配置摘要。

## 验收

只叠加显式选择的一层，命令行允许覆盖的参数优先，三个命令解析一致。另需指定未知环境、缺少引用或重复键，确认提交前失败，不跨环境回退，不回显敏感值。保存摘要与脱敏输出。
