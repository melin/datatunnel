---
schemaVersion: '1.0'
id: TR-TEST-006
type: technical
title: 隔离集成验证与结果追溯
domain: TEST
revision: 1
feature: FEAT-TEST
targetVersion: 1.0.0-dev
approvalStatus: APPROVED
priority: P0
origin: NEW
sources:
- QA02
dependsOn: [TR-TEST-003, TR-TEST-005]
components: [dev/risks, dev/spark, .github/workflows, tools/requirements]
---

# TR-TEST-006 · 隔离集成验证与结果追溯

## 范围与非目标

研发与发布评审者需要按提交重现隔离测试并识别缺失组合。沿用双 Spark、四种 JDK 组合，区分产品支持与试验结果。按研发治理版本 1.0.0-dev 统计，不扩大 5.0 的产品支持范围。排除 CDC、外部生产写入、自动发布和自动变更正式验收状态。

## 验收标准

### AC-TR-TEST-006-01 场景选择与门禁

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 分别改变规划文档、JDBC、共享模块和未知路径。

**When** 计算必需矩阵并删除一项结果。

**Then** 仅规划 Markdown 可走原轻量路径。缺项、重复、失败、跳过、取消或错构件时拒绝通过。

### AC-TR-TEST-006-02 隔离与清理

```yaml
required: true
verification: [integration]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 两个运行使用相同逻辑表名。

**When** 并发启动后中断一个运行并执行回收。

**Then** 命名空间、端口、目录、凭据互相隔离。仅回收中断任务资源，另一端仍可完成，日志不含凭据。

### AC-TR-TEST-006-03 数据核对

```yaml
required: true
verification: [end-to-end]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 使用固定种子和包含空值、重复键、中文及精度边界的数据集。

**When** 执行 SQL、CLI 与 SDK，再注入等行数的错值、重复或遗漏。

**Then** 三入口按声明的类型和多重集核对。识别每类差异，输出脱敏定位信息。

### AC-TR-TEST-006-04 故障保护

```yaml
required: true
verification: [fault-injection]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 预存目标快照及依赖，设置分片和提交故障点。

**When** 中断写入并分别模拟已确认失败或提交回执丢失。

**Then** 受保护覆盖保留原目标或预检拒绝，未知提交禁止自动重放，输出故障点和可核实的副作用。

### AC-TR-TEST-006-05 证据绑定

```yaml
required: true
verification: [unit]
environments: [host]
```

**Given** 输入真实测试记录及相同 Spark/JDK 下不同方言或方向的替换记录。

**When** 校验清单并生成待审证据。

**Then** 拒绝错提交、错摘要、旧修订、缺方向及跨协议替换。只生成待审文件，保留失败和未执行原因。
