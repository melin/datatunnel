---
schemaVersion: '1.0'
id: TR-BUILD-004
type: technical
title: 双线标准发行包
domain: BUILD
revision: 1
targetVersion: 5.0.0
feature: FEAT-BUILD
approvalStatus: REVIEWING
priority: P0
origin: NEW
sources:
- D2R1Q03
- D2R1Q04
- D2R2Q01
- D2R2Q02
- D2R2Q03
- D2R2Q05
- D2R2Q06
- D2R2Q08
- D2R2Q09
- D2R2Q23
- D2R5Q01
- CR-RELEASE-001
components:
- pom.xml
- assembly
dependsOn: []
---

# TR-BUILD-004 · 双线标准发行包

## 范围

- 推荐 ./mvnw clean package -Pspark-3.5 或 -Pspark-4.1。
- tar.gz 解压即用，外置 Spark 与受许可限制依赖，无 install.py。
- 标准 Maven package 直接生成运行包，无额外打包脚本。
- 默认 spark-3.5。
- 支持合规系统 Maven，Enforcer 拒绝错误工具版本。
- 复用 assembly，新增独立 Java cli 模块。
- datatunnel-5.0.0-SNAPSHOT-spark-3.5_2.12.tar.gz 和 4.1_2.13 同构命名，清单写补丁版本。
- 每线一个标准包，另有插件和 SDK JAR/POM，不分 full/lite，无 Docker 前置。
- 包含 bin/datatunnel、环境模板、conf、lib、connectors、drivers、examples、LICENSE、NOTICE、README、release.json、SHA256SUMS，支持只读安装和外部日志临时目录。
- 用户包排除测试库和研发脚本，内部验证包独立。
- 构建命令指明 assembly/target/ 与 SHA 核验。

### AC-TR-BUILD-004-01 默认构建

```yaml
required: true
verification: [build]
environments: [host]
```

**Given** JDK 17 和空输出目录。

**When** 执行 ./mvnw clean package 并与显式 -Pspark-3.5 对照。

**Then** 两者均只生成 3.5_2.12 标准包，目录和许可齐全，逐项重算摘要一致。

### AC-TR-BUILD-004-02 显式构建

```yaml
required: true
verification: [build]
environments: [host]
```

**Given** 独立检出及合规系统 Maven。

**When** 分别用 Wrapper 和系统 Maven 指定 -Pspark-4.1，再尝试双 profile 和错误 Maven。

**Then** 合法构建仅含 4.1_2.13，清单含实际补丁版本，非法组合在打包前失败。
