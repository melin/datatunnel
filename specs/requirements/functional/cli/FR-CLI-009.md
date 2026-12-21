---
schemaVersion: '1.0'
id: FR-CLI-009
type: functional
title: 交互终端
domain: CLI
revision: 1
targetVersion: 5.0.0
feature: FEAT-CLI
approvalStatus: REVIEWING
priority: P0
origin: NEW
sources:
- D2R3Q01
- D2R4Q06
- D2R4Q07
- D2R4Q08
- D2R4Q09
- D2R4Q10
- CR-RELEASE-001
components:
- cli
- core
dependsOn:
- FR-SQL-006
---

# FR-CLI-009 · 交互终端

## 范围

- sql 支持文件、表达式及交互。
- JLine 3 历史与补全，非交互无横幅。
- 多行和 HELP、EXIT、QUIT、CLEAR、HISTORY、SOURCE file.sql、SHOW CONNECTORS 仅限终端元命令。
- 首期补全关键字、名称、连接器参数，后续元数据补全须超时与缓存。
- 默认内存历史，显式启用 ~/.datatunnel/history，最多 1000 条，过滤敏感输入。
- Ctrl+C 清空或取消 JobGroup，不回滚，Ctrl+D 退出。

### AC-FR-CLI-009-01 交互控制

```yaml
required: true
verification: [integration]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 伪终端、重定向输入和含敏感值历史。

**When** 回放多行、补全、全部元命令、Ctrl+C、Ctrl+D，并写入超过千条历史。

**Then** 非交互无横幅，取消后可继续，默认不落盘，启用时仅保留最近千条非敏感历史。
