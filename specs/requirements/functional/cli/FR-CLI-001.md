---
schemaVersion: '1.0'
id: FR-CLI-001
type: functional
title: CLI 运行与退出状态
domain: CLI
revision: 1
feature: FEAT-CLI
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q11
- Q61
dependsOn: []
components:
- assembly
---

# FR-CLI-001 · CLI 运行与退出状态

## 使用场景与规则

相同 SQL 文件和 JSON 定义。从独立 CLI 执行 run、validate、explain时，执行行集一致，只读无副作用，JSON 与日志分流。参数错误和运行失败分别发生时，返回可区分的非零状态。

## 范围

适用于 5.0.0 的命令行。部分成功、参数错误和执行失败均返回可区分的非零状态。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-FR-CLI-001-01 从独立 CLI 执行 run、validate、explain

```yaml
required: true
verification:
- end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 相同 SQL 文件和 JSON 定义。

**When** 从独立 CLI 执行 run、validate、explain。

**Then** 执行行集一致，只读无副作用，JSON 与日志分流。

### AC-FR-CLI-001-02 参数错误和运行失败分别发生

```yaml
required: true
verification:
- end-to-end
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 相同 SQL 文件和 JSON 定义。

**When** 参数错误和运行失败分别发生。

**Then** 返回可区分的非零状态。
