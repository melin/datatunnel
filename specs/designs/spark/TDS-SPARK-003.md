---
schemaVersion: '1.0'
id: TDS-SPARK-003
type: design
title: 外置 Spark 校验与提交
domain: SPARK
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- TR-SPARK-005
references:
- docs/planning/distribution-decisions.md
- docs/planning/distribution-plan.md
---

# TDS-SPARK-003 · 外置 Spark 校验与提交

## 接口与执行流程

读取 release.json 和 SPARK_HOME/jars 的版本、类签名与来源。提交前按策略检查兼容性，用 ProcessBuilder 参数数组调用 spark-submit，仅允许已登记参数。固定应用入口，拒绝覆盖类路径的冲突配置。子进程失败保留诊断，不重放。

## 验证边界

- AC-TR-SPARK-005-01 由 core/assembly/cli 保证。分别以 compatible、strict 预检并对合法环境提交 local[2]，核对认证组合可运行，兼容补丁仅默认模式告警放行，其他不兼容组合均在提交前被拒。

3.5 使用 Scala 2.12 和 JDK 11/17，4.1 使用 Scala 2.13 和 JDK 17/21。构建使用 JDK 17。按各 AC 环境分别留证，未实测组合不推定通过。失败保留原包与脱敏诊断，按变更单 CR-RELEASE-001 回退。
