---
schemaVersion: '1.0'
id: TASK-CLI-001
type: task
title: CLI 运行与退出状态
domain: CLI
revision: 1
status: IN_REVIEW
size: M
targetVersion: 5.0.0
milestone: M6
workPackage: M6.1
requirements:
- FR-CLI-001
designs:
- TDS-CLI-001
dependsOn: []
criteria:
- AC-FR-CLI-001-01
- AC-FR-CLI-001-02
components:
- assembly
verification:
- end-to-end
---

# TASK-CLI-001 · CLI 运行与退出状态

## 交付目标

验收候选包。落实CLI 运行与退出状态，起始检查范围为 `assembly`。CLI 调用同一 SDK 与 spark-submit，区分只读命令和执行命令，报告与日志分离。

## 实施边界

在隔离环境准备相同 SQL 文件和 JSON 定义。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。部分成功、参数错误和执行失败均返回可区分的非零状态。不改变无关通路的兼容语义。

## 验收与交付

1. 从独立 CLI 执行 run、validate、explain，核对执行行集一致，只读无副作用，JSON 与日志分流。
2. 参数错误和运行失败分别发生，核对返回可区分的非零状态。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
