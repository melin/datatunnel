---
schemaVersion: '1.0'
id: FR-CLI-006
type: functional
title: Java CLI 与历史调度协议
domain: CLI
revision: 1
targetVersion: 5.0.0
feature: FEAT-CLI
approvalStatus: REVIEWING
priority: P0
origin: NEW
sources:
- D2R1Q05
- D2R2Q14
- D2R2Q15
- D2R2Q16
- D2R2Q17
- D2R2Q18
- D2R2Q19
- D2R3Q20
- D2R3Q22
- D2R4Q20
- D2R4Q21
- D2R4Q25
- D2R5Q05
- D2R5Q06
- D2R5Q07
- CR-RELEASE-001
components:
- cli
- core
- sdk
- dev/cli
dependsOn:
- TR-SPARK-005
---

# FR-CLI-006 · Java CLI 与历史调度协议

## 范围

- 薄 Shell 启动 Java CLI，保留 version、doctor、plugins list、validate、explain、run。
- SPI 发现，保留默认 JSON，显式人读格式，发现不等于 AVAILABLE。
- Java 11 独立 CLI，复用 SDK 和 BatchCli。
- 使用 Picocli。
- Shell 到 Java 再到 Spark 子进程，保护标准输入、凭据和报告。
- version、doctor、help、plugins list 不启动 SparkSession。
- 保持 --sql-file/--config、--bindings、--profile、--param、JSON、退出码 0/2/3/4/5、inputDigest 的 Python json.dumps(sort_keys=True) 转义与空格，未知提交不重试。
- stdout 仅结果或 JSON，进度与日志走 stderr。
- 保留 DT-ARG、DEP、RUN、COMMIT-UNKNOWN、UNKNOWN 分类并补充排查指引。
- Python CLI 仅保留旧协议测试夹具。
- 新旧差分用独立数据库，仅屏蔽易变标识。
- 保持历史 SQL、JDBC、覆盖、提交重试、Kafka 普通消息、SDK 语义，不增加 CDC。
- Java 11 CLI 编译不依赖 Spark、Scala 或 Core，用 SDK 与进程边界。
- Picocli、JLine 3、Jackson、SLF4J、Log4j2、Properties、NIO、ProcessBuilder、MessageDigest、ZIP，不引入 Spring/Guice。
- Core 内 SqlApplication、JobApplication、PluginApplication、SparkSessionFactory、SqlScriptExecutor、ExecutionReporter 复用 BatchCli。

### AC-FR-CLI-006-01 调度差分

```yaml
required: true
verification: [integration]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 旧 CLI 夹具、相同输入和独立数据库，含 Unicode、空格、错误配置与提交中断。

**When** 对照所有历史子命令、标准流、inputDigest、报告、退出码及表内容。

**Then** 除白名单易变标识外相同，覆盖 0/2/3/4/5，轻命令无会话，未知提交仅尝试一次。
