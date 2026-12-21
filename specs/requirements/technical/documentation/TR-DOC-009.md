---
schemaVersion: '1.0'
id: TR-DOC-009
type: technical
title: 五分钟用户入口
domain: DOC
revision: 1
targetVersion: 5.0.0
feature: FEAT-DOC
approvalStatus: REVIEWING
priority: P0
origin: NEW
sources:
- D2R1Q06
- D2R1Q07
- D2R1Q08
- D2R1Q10
- D2R2Q22
- D2R4Q01
- D2R5Q12
- D2R5Q13
- CR-RELEASE-001
components:
- README.md
- docs
- examples
- dev/docs
dependsOn:
- FR-CLI-007
---

# TR-DOC-009 · 五分钟用户入口

## 范围

- 文档优先级为 Spark SQL、CLI、spark-submit、SDK。
- Linux/macOS 仅要求 JDK、Spark、Bash、Wrapper，无需预装 Maven、Scala、Node、Docker、jq 或 Python。
- 用户路径与开发规划分离，不要求执行研发治理及文档测试。
- 需求正式登记，早期代号 D1.1 由 D2 取代。
- 示例顺序为 SQL→Log、转换、H2→H2、MySQL→Hive、Hive→S3。
- 统一里程碑 D2，替代 D1.1 展示名。
- README 仅首次使用。
- 备好 JDK、Spark 和压缩包后五分钟跑通，下载耗时单列。

### AC-TR-DOC-009-01 首次使用

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 已准备 JDK、Spark 和发行包的新用户目录。

**When** 仅照 README 和入门页逐步执行并计时。

**Then** 五分钟内得到示例结果，不需要 Python、研发工具或源码，下载时间另记。
