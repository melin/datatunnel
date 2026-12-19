---
schemaVersion: '1.0'
id: TASK-CONN-001
type: task
title: 发行能力盘点
domain: CONN
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M0
workPackage: M0.2
requirements:
- TR-CONN-001
designs:
- TDS-COMPAT-001
dependsOn: []
criteria:
- AC-TR-CONN-001-01
- AC-TR-CONN-001-02
components:
- connectors
- common
verification:
- review
completion:
  commit: 83037e8efeafff1df7586351fb1604ee79181d75
  report: specs/reports/5.0.0/M0/TASK-CONN-001.md
  expected: 按方向区分声明、注册和执行，仅有读包时提示缺写
  actual: 源码 69、包内 50，Hive 读、Spark 读、Log 写实测通过，reader-only.tar.gz 样例写方向显示声明缺包且 NOT_RUN
---

# TASK-CONN-001 · 发行能力盘点

## 交付目标

冻结基线。落实发行能力盘点，起始检查范围为 `connectors`。把输入 SQL、环境、预期行集及错误位置绑定为语料条目，按包内 SPI 分方向取样。

## 实施边界

在隔离环境准备同一版本的 README、SPI 与发行包。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。源码、说明和发行物三列分别记录，未经执行的方向不得列为通过。不改变无关通路的兼容语义。

## 验收与交付

1. 按标识和方向生成差异清单，核对能分辨声明、已注册和已实测三种事实。
2. 声明有写入而安装包仅含读取，核对该写入标为缺口并附包名。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
