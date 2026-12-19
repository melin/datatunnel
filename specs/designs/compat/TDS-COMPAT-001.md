---
schemaVersion: '1.0'
id: TDS-COMPAT-001
type: design
title: 存量行为快照
domain: COMPAT
revision: 1
status: REVIEWING
requirements:
- TR-TEST-001
- TR-CONN-001
targetVersion: 5.0.0
references:
- docs/planning/02-current-state.md
---

# TDS-COMPAT-001 · 存量行为快照

## 设计边界

依据 [既有设计](../../../docs/planning/02-current-state.md)。把输入 SQL、环境、预期行集及错误位置绑定为语料条目，按包内 SPI 分方向取样。

## 状态与失败

源码、说明和发行物三列分别记录，未经执行的方向不得列为通过。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- TR-TEST-001 · 采集 CTE、星号、别名和转义语句，核对每类均保存输入、环境、预期行集或错误。遇到含实际凭据的样本时，入库样本只保留引用且仍可替换重放。
- TR-CONN-001 · 按标识和方向生成差异清单，核对能分辨声明、已注册和已实测三种事实。声明有写入而安装包仅含读取时，该写入标为缺口并附包名。
