---
schemaVersion: '1.0'
id: TASK-BUILD-001
type: task
title: 父工程解析
domain: BUILD
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M0
workPackage: M0.1
requirements:
- TR-BUILD-001
designs:
- TDS-BUILD-001
dependsOn: []
criteria:
- AC-TR-BUILD-001-01
- AC-TR-BUILD-001-02
components:
- pom.xml
- assembly/pom.xml
verification:
- build
completion:
  commit: 4bd4330b8aeed3fe6a608744591740130a52f11c
  report: specs/reports/5.0.0/M0/TASK-BUILD-001.md
  expected: 根与子模块版本、来源一致并记录插件；第二个空仓库重新构建
  actual: 25 个活动模块的有效模型均为 5.0.0-SNAPSHOT，根及连接器父坐标匹配，插件清单一致；两次独立 checkout 和空 Maven 本地仓库 verify 成功，均无工作区差异，未解析外部 DataTunnel
    父包
---

# TASK-BUILD-001 · 父工程解析

## 交付目标

冻结基线。落实父工程解析，起始检查范围为 `pom.xml`。从根聚合模型追踪 parent.relativePath 与 effective POM，记录插件版本，再以隔离 localRepository 重建。

## 实施边界

在隔离环境准备空 Maven 本地仓库和全新检出。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。阻断回退到工作站预装父包，保留首次解析失败日志。不改变无关通路的兼容语义。

## 验收与交付

1. 解析根项目与子模块 effective POM，核对父版本和来源一致，保留插件版本清单。
2. 改用第二个全空的隔离缓存重建，核对仍能从检出与声明仓库构建。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
