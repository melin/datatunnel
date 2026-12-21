---
schemaVersion: '1.0'
id: TASK-SPARK-006
type: task
title: 外置 Spark 校验与提交
domain: SPARK
revision: 1
targetVersion: 5.0.0
status: IN_PROGRESS
size: M
requirements:
- TR-SPARK-005
designs:
- TDS-SPARK-003
criteria:
- AC-TR-SPARK-005-01
dependsOn:
- TASK-BUILD-005
workPackage: D2.3
milestone: D2
components:
- core
- assembly
- cli
verification:
- integration
---

# TASK-SPARK-006 · 外置 Spark 校验与提交

## D2-A 交付

读取 release.json 和 SPARK_HOME/jars 的版本、类签名与来源。提交前按策略检查兼容性，用 ProcessBuilder 参数数组调用 spark-submit，仅允许已登记参数。固定应用入口，拒绝覆盖类路径的冲突配置。子进程失败保留诊断，不重放。

## 回归

- A07 运行线预检。分别以 compatible、strict 预检并对合法环境提交 local[2]。预期认证组合可运行，兼容补丁仅默认模式告警放行，其他不兼容组合均在提交前被拒。
