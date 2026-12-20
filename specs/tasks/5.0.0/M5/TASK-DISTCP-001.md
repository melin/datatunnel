---
schemaVersion: '1.0'
id: TASK-DISTCP-001
type: task
title: 文件复制兼容
domain: DISTCP
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M5
workPackage: M5.3
requirements:
- FR-DISTCP-001
designs:
- TDS-CONN-002
dependsOn:
- TASK-FILE-001
criteria:
- AC-FR-DISTCP-001-01
- AC-FR-DISTCP-001-02
components:
- distcp
verification:
- integration
completion:
  commit: 35a6d4c2538c5b4a671ea0b521e4937b1da4dc89
  report: specs/reports/5.0.0/M5/TASK-DISTCP-001.md
  expected: 按排除规则执行无删除复制并开启限速，核对目标清单及内容一致，记录实际限速范围。复制中断，核对报告未完成文件且不误报整批成功
  actual: 保留目标旧文件、排除 tmp、逐字节核对 1 MiB 文件。配置每 Executor JVM 每秒 524288 字节，含调度实测 5289 到 7282 毫秒。限速传输中断返回含 interrupted.bin 的失败且未发布目标
---

# TASK-DISTCP-001 · 文件复制兼容

## 交付目标

认证真实通路。落实文件复制兼容，起始检查范围为 `distcp`。按协议、驱动、目标版本、方向建认证记录，复制与导出使用独立目录和输出清单。

## 实施边界

在隔离环境准备临时源树包含普通文件与排除项。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。旧插件可发现不等于可写，未通过真实方向测试不得标为正式支持。不改变无关通路的兼容语义。

## 验收与交付

1. 按排除规则执行无删除复制并开启限速，核对目标清单及内容一致，记录实际限速范围。
2. 复制中断，核对报告未完成文件且不误报整批成功。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
