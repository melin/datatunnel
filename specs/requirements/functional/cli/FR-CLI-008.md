---
schemaVersion: '1.0'
id: FR-CLI-008
type: functional
title: 配置覆盖与凭据引用
domain: CLI
revision: 1
targetVersion: 5.0.0
feature: FEAT-CLI
approvalStatus: REVIEWING
priority: P0
origin: NEW
sources:
- D2R3Q04
- D2R3Q16
- D2R3Q17
- D2R3Q18
- D2R3Q19
- CR-RELEASE-001
components:
- cli
- core
- assembly
dependsOn:
- TR-CONN-003
---

# FR-CLI-008 · 配置覆盖与凭据引用

## 范围

- 参数、配置和环境变量分命名空间，缺失拒绝，敏感值仅走绑定。
- datatunnel-defaults.conf 使用 Java Properties，另有 env.sh、log4j2.properties、connections.json、dev/test/prod.json。
- CLI 优先于指定属性文件、默认文件和内置值，--param 优先于 profile 与公共值，端点整体替换，同层重复拒绝。
- --conf-dir 优先于 DATATUNNEL_CONF_DIR 和 conf，只读安装、日志和临时目录分离。
- ${env.} 引用凭据，日志、UI、计划、argv 和 Executor 不泄露明文。

### AC-FR-CLI-008-01 分层配置

```yaml
required: true
verification: [integration]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 四层属性、同名连接、环境引用、重复键和敏感绑定。

**When** 组合覆盖并对缺失、重复、明文输入做反例。

**Then** 按已登记顺序取值，无跨端点字段拼接，非法输入拒绝，所有诊断脱敏。
