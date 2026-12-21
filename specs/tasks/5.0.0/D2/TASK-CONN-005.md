---
schemaVersion: '1.0'
id: TASK-CONN-005
type: task
title: 离线插件与单活版本
domain: CONN
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- FR-CONN-004
designs:
- TDS-CONN-003
criteria:
- AC-FR-CONN-004-01
dependsOn:
- TASK-TEST-004
workPackage: D2.4
milestone: D2
components:
- connectors
- cli
- assembly
verification:
- integration
completion:
  commit: eb1e4862016434635c00caf2ecb0f2ba16691a22
  report: specs/reports/5.0.0/D2/TASK-CONN-005.md
  expected: 离线安装时校验模块、兼容版本、逐文件摘要和 SPI，原子激活，运行快照不变。
  actual: 双线四组 JDK 进程探针通过。竞争激活只成功一次，切换前中断保留旧指针，运行锁阻止移除，释放后能回退并移除。拒绝路径穿越、绝对路径、链接和重复文件。
---

# TASK-CONN-005 · 离线插件与单活版本

## D2-B 交付

ZIP 按物理模块生成，描述与 SPI 双向核对。拒绝绝对路径、穿越、链接及重复条目。文件锁内同盘暂存并原子替换 active.json，失败保持旧指针，禁止移除在用版本。启动冻结所选路径与摘要。

## 回归

- A12 插件生命周期。离线安装、核验、切换、并发激活、回退和移除，切换前注入中断。预期新任务只见一个活动版本，运行任务不变，非法输入无越界写入，中断保留旧版本。
