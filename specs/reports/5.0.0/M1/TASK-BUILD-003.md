# TASK-BUILD-003 · TR-BUILD-003

实现提交 `1aec48dc18d6819252bdcf7e30de621f7191fd98`，设计 TDS-BUILD-002。

## 预期

Wrapper 按根 POM 选择互斥版本及目标名称。

## 实测

JDK 17 下 Maven 3.9.16 两个 Profile 均生成带 spark-3.5_2.12 或 spark-4.1_2.13 的 API JAR，同时选择两者在 validate 抛出 Conflicting profiles。

复现见 `bash dev/check-profiles.sh`。本机使用本地第三方 Maven 镜像和隔离仓库。4.1 首次组装暴露 ParseException 构造器差异和 Hadoop 依赖缺口。此项只验证版本选择与命名，全包由后续适配和矩阵验证。
