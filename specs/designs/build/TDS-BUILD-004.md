---
schemaVersion: '1.0'
id: TDS-BUILD-004
type: design
title: 可复现构建与离线切换
domain: BUILD
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- TR-BUILD-005
references:
- docs/planning/distribution-decisions.md
- docs/planning/distribution-plan.md
---

# TDS-BUILD-004 · 可复现构建与离线切换

## 接口与执行流程

将测试报告移出打包输入，按镜像 ID、JDK、Wrapper 和两线依赖分缓存。离线缺项报告坐标并停止，不回落公网。每次 clean 后核对归档、依赖树和生成源码的 Scala 后缀。

## 验证边界

- AC-TR-BUILD-005-01 由 pom.xml/assembly/.mvn 保证。依次运行 clean package -DskipTests、clean verify、install 并用外部工程解析 SDK，核对跳测包完整，全量测试实际执行，SDK JAR/POM 可解析。
- AC-TR-BUILD-005-02 由 pom.xml/assembly/.mvn 保证。断网双线执行 ./mvnw -o clean package，并在副本移除一个必需依赖，核对完整缓存可构建，缺项报错且无网络请求。
- AC-TR-BUILD-005-03 由 pom.xml/assembly/.mvn 保证。按 3.5、4.1、3.5 连续 clean package，核对每步与隔离构建的模块和运行线一致，无异线残留。

3.5 使用 Scala 2.12 和 JDK 11/17，4.1 使用 Scala 2.13 和 JDK 17/21。构建使用 JDK 17。按各 AC 环境分别留证，未实测组合不推定通过。失败保留原包与脱敏诊断，按变更单 CR-RELEASE-001 回退。
