---
schemaVersion: '1.0'
id: TASK-SDK-003
type: task
title: 外部插件认证
domain: SDK
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M4
workPackage: M4.3
requirements:
- TR-SDK-001
designs:
- TDS-SDK-001
dependsOn:
- TASK-SDK-002
- TASK-CONN-004
criteria:
- AC-TR-SDK-001-01
- AC-TR-SDK-001-02
components:
- api
verification:
- integration
completion:
  commit: 89799b74fffc16227b3ac186155c436a5e516fa1
  report: specs/reports/5.0.0/M4/TASK-SDK-003.md
  expected: 独立构建、离线安装并运行读取 TCK，核对无需编译 Core，真实读到样本行。将仅读插件作为目标，核对认证拒绝写入方向
  actual: build.sh 仅传已编译 API 与 Spark 库。certify.sh 在空目录安装 sample.jar 并核对来源，独立进程读取 41、42 两行。WRITE、无服务描述和缺实现类全部拒绝
---

# TASK-SDK-003 · 外部插件认证

## 交付目标

扩展插件。落实外部插件认证，起始检查范围为 `api`。由统一字段模型导出 HELP、JSON Schema 和 SDK 模板，按方向组装 TCK。

## 实施边界

在隔离环境准备空白环境和外部最小 Source 工程。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。空白环境安装，错误描述和缺依赖必须可诊断。不改变无关通路的兼容语义。

## 验收与交付

1. 独立构建、离线安装并运行读取 TCK，核对无需编译 Core，真实读到样本行。
2. 将仅读插件作为目标，核对认证拒绝写入方向。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
