---
schemaVersion: '1.0'
id: TASK-CORE-002
type: task
title: 参数与逻辑数据源
domain: CORE
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M3
workPackage: M3.2
requirements:
- FR-CORE-002
designs:
- TDS-SQL-002
dependsOn: []
criteria:
- AC-FR-CORE-002-01
- AC-FR-CORE-002-02
components:
- core
verification:
- integration
completion:
  commit: 66ddafd1214f1a729182edd0ab756e7e2a891d8c
  report: specs/reports/5.0.0/M3/TASK-CORE-002.md
  expected: 绑定类型化窗口并查看报告，核对来源可定位且无凭据明文或二次替换。引用不存在的参数，核对停止并报告参数路径
  actual: BindingChecks 用 H2 核对 [4,9) 仅写入 4=3.45，重复凭据引用只解析一次，含嵌套占位符的随机密码未展开且不进入报告。缺失参数报告 source.options.windowStart 与 param.absent，SDK
    六测通过
---

# TASK-CORE-002 · 参数与逻辑数据源

## 交付目标

迁移语法。落实参数与逻辑数据源，起始检查范围为 `core`。绑定类型化参数、DataSourceProvider 与逻辑引用，再执行静态和环境两级校验。

## 实施边界

在隔离环境准备逻辑连接、运行参数和凭据引用。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。只读入口禁止建表、写位点与回显密钥，缺插件在业务读取前失败。不改变无关通路的兼容语义。

## 验收与交付

1. 绑定类型化窗口并查看报告，核对来源可定位且无凭据明文或二次替换。
2. 引用不存在的参数，核对停止并报告参数路径。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
