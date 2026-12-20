---
schemaVersion: '1.0'
id: TASK-BUILD-002
type: task
title: 构建插件基线
domain: BUILD
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M0
workPackage: M0.1
requirements:
- TR-BUILD-002
designs:
- TDS-BUILD-001
dependsOn:
- TASK-BUILD-001
criteria:
- AC-TR-BUILD-002-01
- AC-TR-BUILD-002-02
components:
- pom.xml
- assembly/pom.xml
verification:
- build
completion:
  commit: 2d0a466a678bf6d67a38d18023aaffae68020ac5
  report: specs/reports/5.0.0/M0/TASK-BUILD-002.md
  expected: 正常校验和构建不改写源码；不合规样本失败并保留原文件
  actual: 两轮 verify 均通过，DistCp 共两项测试每轮全部通过，工作区干净；两轮临时 InvalidLayout.java 均被 Spotless 拒绝，日志定位文件且字节未变
---

# TASK-BUILD-002 · 构建插件基线

## 交付目标

冻结基线。落实构建插件基线，起始检查范围为 `pom.xml`。从根聚合模型追踪 parent.relativePath 与 effective POM，记录插件版本，再以隔离 localRepository 重建。

## 实施边界

在隔离环境准备同时包含 Java 和 Scala 的模块。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。阻断回退到工作站预装父包，保留首次解析失败日志。不改变无关通路的兼容语义。

## 验收与交付

1. 执行 validate 和构建，核对插件加载成功且源码差异为空。
2. 加入格式不合规的临时样本，核对检查失败并指明文件，构建不自动重写。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
