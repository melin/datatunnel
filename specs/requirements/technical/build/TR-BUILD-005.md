---
schemaVersion: '1.0'
id: TR-BUILD-005
type: technical
title: 可复现构建与离线切换
domain: BUILD
revision: 1
targetVersion: 5.0.0
feature: FEAT-BUILD
approvalStatus: REVIEWING
priority: P0
origin: NEW
sources:
- D2R2Q04
- D2R5Q02
- D2R5Q03
- D2R5Q04
- CR-RELEASE-001
components:
- pom.xml
- assembly
- .mvn
dependsOn:
- TR-BUILD-004
---

# TR-BUILD-005 · 可复现构建与离线切换

## 范围

- package -DskipTests 可用，verify 全量，install 支持 SDK，不依赖 Surefire 报告。
- Central 优先，厂商仓库限定范围，支持 Nexus/Artifactory settings，固定版本。
- 预热 Wrapper 与依赖后同镜像 -o 离线，不引入动态依赖。
- 同树 3.5→4.1→3.5 清洁切换检查残留，CI 另有隔离构建。

### AC-TR-BUILD-005-01 跳测打包

```yaml
required: true
verification: [build]
environments: [host]
```

**Given** 无历史测试报告。

**When** 依次运行 clean package -DskipTests、clean verify、install 并用外部工程解析 SDK。

**Then** 跳测包完整，全量测试实际执行，SDK JAR/POM 可解析。

### AC-TR-BUILD-005-02 离线

```yaml
required: true
verification: [build]
environments: [host]
```

**Given** 固定镜像已预热 Wrapper 和两线依赖。

**When** 断网双线执行 ./mvnw -o clean package，并在副本移除一个必需依赖。

**Then** 完整缓存可构建，缺项报错且无网络请求。

### AC-TR-BUILD-005-03 原地切换

```yaml
required: true
verification: [build]
environments: [host]
```

**Given** 同一源码树。

**When** 按 3.5、4.1、3.5 连续 clean package。

**Then** 每步与隔离构建的模块和运行线一致，无异线残留。
