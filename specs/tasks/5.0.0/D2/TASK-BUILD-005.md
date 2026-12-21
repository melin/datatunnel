---
schemaVersion: '1.0'
id: TASK-BUILD-005
type: task
title: 双线标准发行包
domain: BUILD
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- TR-BUILD-004
designs:
- TDS-BUILD-003
criteria:
- AC-TR-BUILD-004-01
- AC-TR-BUILD-004-02
dependsOn: []
workPackage: D2.1
milestone: D2
components:
- pom.xml
- assembly
verification:
- build
completion:
  commit: bcafdfe58e47bd8686550ec9c67969fffd0648ee
  report: specs/reports/5.0.0/D2/TASK-BUILD-005.md
  expected: 预期双线各产生一份标准包，拒绝混合 Profile 和不支持的 Maven。
  actual: 实测 JDK 17 默认全量 package、显式 3.5 跳测打包、独立检出 4.1 的 Wrapper 与系统 Maven 打包通过，反例均被拒绝。
---

# TASK-BUILD-005 · 双线标准发行包

## D2-A 交付

沿用 assembly/target 和现有文件名。reactor 先产出 CLI 启动入口和各模块 JAR，再由 Maven 在暂存树按许可清单分拣。由 JDK 工具生成 release.json、按相对路径排序的 SHA256SUMS（排除自身）与归档外部 SHA-256。拒绝重复路径、越界链接和跨线依赖，失败不提升暂存产物。CLI 行为由后续任务补齐。

## 回归

- A01 默认构建。执行 ./mvnw clean package 并与显式 -Pspark-3.5 对照。预期两者均只生成 3.5_2.12 标准包，目录和许可齐全，逐项重算摘要一致。
- A02 显式构建。分别用 Wrapper 和系统 Maven 指定 -Pspark-4.1，再尝试双 profile 和错误 Maven。预期合法构建仅含 4.1_2.13，清单含实际补丁版本，非法组合在打包前失败。
