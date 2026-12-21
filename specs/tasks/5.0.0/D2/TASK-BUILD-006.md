---
schemaVersion: '1.0'
id: TASK-BUILD-006
type: task
title: 可复现构建与离线切换
domain: BUILD
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- TR-BUILD-005
designs:
- TDS-BUILD-004
criteria:
- AC-TR-BUILD-005-01
- AC-TR-BUILD-005-02
- AC-TR-BUILD-005-03
dependsOn:
- TASK-BUILD-005
workPackage: D2.1
milestone: D2
components:
- pom.xml
- assembly
- .mvn
verification:
- build
completion:
  commit: 3ba58719102ba20fff4f34962f46e3ef55d9248d
  report: specs/reports/5.0.0/D2/TASK-BUILD-006.md
  expected: 预期 package 无须测试报告，离线切换无交叉污染，完整 verify 与独立 SDK 消费者可运行。
  actual: JDK 17 同一隔离检出离线 3.5、4.1、3.5 往返跳测打包及校验通过，独立 SDK 离线编译成功，移除临时仓库的 SDK JAR 后报缺失坐标。
---

# TASK-BUILD-006 · 可复现构建与离线切换

## D2-A 交付

将测试报告移出打包输入，按镜像 ID、JDK、Wrapper 和两线依赖分缓存。离线缺项报告坐标并停止，不回落公网。每次 clean 后核对归档、依赖树和生成源码的 Scala 后缀。

## 回归

- A03 跳测打包。依次运行 clean package -DskipTests、clean verify、install 并用外部工程解析 SDK。预期跳测包完整，全量测试实际执行，SDK JAR/POM 可解析。
- A04 离线。断网双线执行 ./mvnw -o clean package，并在副本移除一个必需依赖。预期完整缓存可构建，缺项报错且无网络请求。
- A05 原地切换。按 3.5、4.1、3.5 连续 clean package。预期每步与隔离构建的模块和运行线一致，无异线残留。
