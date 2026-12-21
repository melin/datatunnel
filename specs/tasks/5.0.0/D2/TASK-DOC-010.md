---
schemaVersion: '1.0'
id: TASK-DOC-010
type: task
title: 连接器指南与迁移演练
domain: DOC
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- TR-DOC-010
designs:
- TDS-DOC-010
criteria:
- AC-TR-DOC-010-01
- AC-TR-DOC-010-02
dependsOn:
- TASK-SPARK-007
workPackage: D2.9
milestone: D2
components:
- docs
- examples
- dev/docs
verification:
- end-to-end
- review
completion:
  commit: e0be5c58215248280ca0eb5ca658c2b5eecf36d0
  report: specs/reports/5.0.0/D2/TASK-DOC-010.md
  expected: 逐页核对方向与示例并阻止未知批次回退
  actual: 38 页结构、链接和示例检查通过，双包切换与回退演练通过
---

# TASK-DOC-010 · 连接器指南与迁移演练

## D2-C 交付

从 SPI 生成页面索引和事实段，手写风险与未验证组合。并排安装且分离配置备份，停止新提交，核对在途作业与已写数据，再以同盘原子操作切换 current。

## 回归

- A17 迁移回退。切换后模拟失败，先核对提交和目标再恢复链接及配置。预期未知时暂停，核对后旧版可运行，无重复提交、数据回写或旧目录覆盖。
- A18 用户手册。逐页检查 38 个服务、14 个章节、方向和版本差异。预期无漏页、错误别名或失效链接，未验证能力有明示，示例指向实际文件。
