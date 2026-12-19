---
schemaVersion: '1.0'
id: NFR-REC-001
type: non-functional
title: 未知提交禁止盲重试
domain: REC
revision: 1
feature: FEAT-REC
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q24
- Q35
- F01
- F02
- F03
dependsOn: []
components:
- core
---

# NFR-REC-001 · 未知提交禁止盲重试

## 使用场景与规则

非幂等写入已发送且回执丢失。触发任务级重试判定时，停止重复追加并标出待核实范围。读取中断或 Executor 重试时，缺失输入不能当空表，尝试行数不重复累计为提交。

## 范围

适用于 5.0.0 的失败恢复。未知提交保留证据并停止，5.0 不承诺跨重启位点补记。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-NFR-REC-001-01 触发任务级重试判定

```yaml
required: true
verification:
- fault-injection
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 非幂等写入已发送且回执丢失。

**When** 触发任务级重试判定。

**Then** 停止重复追加并标出待核实范围。

### AC-NFR-REC-001-02 读取中断或 Executor 重试

```yaml
required: true
verification:
- fault-injection
environments:
- spark-3.5-jdk11
- spark-3.5-jdk17
- spark-4.1-jdk17
- spark-4.1-jdk21
```

**Given** 非幂等写入已发送且回执丢失。

**When** 读取中断或 Executor 重试。

**Then** 缺失输入不能当空表，尝试行数不重复累计为提交。
