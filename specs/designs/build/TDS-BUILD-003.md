---
schemaVersion: '1.0'
id: TDS-BUILD-003
type: design
title: 双线标准发行包
domain: BUILD
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- TR-BUILD-004
references:
- docs/planning/distribution-decisions.md
- docs/planning/distribution-plan.md
---

# TDS-BUILD-003 · 双线标准发行包

## 接口与执行流程

沿用 assembly/target 和现有文件名。reactor 先产出 CLI 启动入口和各模块 JAR，再由 Maven 在暂存树按许可清单分拣。由 JDK 工具生成 release.json、按相对路径排序的 SHA256SUMS（排除自身）与归档外部 SHA-256。拒绝重复路径、越界链接和跨线依赖，失败不提升暂存产物。CLI 行为由后续任务补齐。

## 验证边界

- AC-TR-BUILD-004-01 由 pom.xml/assembly 保证。执行 ./mvnw clean package 并与显式 -Pspark-3.5 对照，核对两者均只生成 3.5_2.12 标准包，目录和许可齐全，逐项重算摘要一致。
- AC-TR-BUILD-004-02 由 pom.xml/assembly 保证。分别用 Wrapper 和系统 Maven 指定 -Pspark-4.1，再尝试双 profile 和错误 Maven，核对合法构建仅含 4.1_2.13，清单含实际补丁版本，非法组合在打包前失败。

3.5 使用 Scala 2.12 和 JDK 11/17，4.1 使用 Scala 2.13 和 JDK 17/21。构建使用 JDK 17。按各 AC 环境分别留证，未实测组合不推定通过。失败保留原包与脱敏诊断，按变更单 CR-RELEASE-001 回退。
