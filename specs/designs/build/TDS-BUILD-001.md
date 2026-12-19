---
schemaVersion: '1.0'
id: TDS-BUILD-001
type: design
title: 清洁构建基线
domain: BUILD
revision: 1
status: REVIEWING
requirements:
- TR-BUILD-001
- TR-BUILD-002
targetVersion: 5.0.0
references:
- docs/planning/12-project-refactoring.md
---

# TDS-BUILD-001 · 清洁构建基线

## 设计边界

依据 [既有设计](../../../docs/planning/12-project-refactoring.md)。从根聚合模型追踪 parent.relativePath 与 effective POM，记录插件版本，再以隔离 localRepository 重建。

## 状态与失败

阻断回退到工作站预装父包，保留首次解析失败日志。执行前保存输入及配置版本。故障时先归类可重试性，再核对是否已经产生外部副作用。

## 验证切片

- TR-BUILD-001 · 解析根项目与子模块 effective POM，核对父版本和来源一致，保留插件版本清单。改用第二个全空的隔离缓存重建时，仍能从检出与声明仓库构建。
- TR-BUILD-002 · 执行 validate 和构建，核对插件加载成功且源码差异为空。加入格式不合规的临时样本时，检查失败并指明文件，构建不自动重写。
