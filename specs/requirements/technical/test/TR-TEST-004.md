---
schemaVersion: '1.0'
id: TR-TEST-004
type: technical
title: 无 Python 发行验证
domain: TEST
revision: 1
targetVersion: 5.0.0
feature: FEAT-TEST
approvalStatus: REVIEWING
priority: P0
origin: NEW
sources:
- D2R1Q01
- D2R1Q02
- D2R1Q09
- D2R3Q23
- D2R3Q24
- D2R3Q25
- CR-RELEASE-001
components:
- .github/workflows
- dev/release
- assembly
dependsOn:
- TR-BUILD-005
- TR-DOC-009
---

# TR-TEST-004 · 无 Python 发行验证

## 范围

- 用户源码构建、安装、使用、诊断全过程无直接或间接 Python 依赖。
- 内部 FRS、钩子、CI、文档生成与发布审计可用 Python 3.11。
- 独立无 Python 门禁覆盖双线构建、CLI、插件、SQL、H2，失败阻止合并。
- distribution.yml 隔离验证无 Python。
- JDK 17 每线构建一次，3.5.8/2.12.18 跑 JDK 11/17，4.1.2/2.13.17 跑 17/21。
- 全新环境回放文档，无源码研发工具和 Maven 缓存。

### AC-TR-TEST-004-01 无 Python 解压

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 无解释器的构建环境和无源码、缓存的独立运行环境。

**When** 双线构建、校验、解压并回放轻命令、插件列表、SQL 和 H2，注入一次缺包。

**Then** 四组合均来自对应同一产物，全程无 Python 调用，缺包或任一失败阻止合并。
