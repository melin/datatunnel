---
schemaVersion: '1.0'
id: TDS-CLI-007
type: design
title: 本地首跑、驱动诊断与凭据保护
domain: CLI
revision: 1
targetVersion: 5.0.0
status: REVIEWING
requirements:
- FR-CLI-007
references:
- docs/planning/distribution-decisions.md
- docs/planning/distribution-plan.md
---

# TDS-CLI-007 · 本地首跑、驱动诊断与凭据保护

## 接口与执行流程

从外置驱动目录读取版本与可选锁，按连接器筛选。doctor 只检查本地类和清单。SQL 文件交 SqlApplication 在单会话执行；绑定只在需要时解析。H2 使用隔离目录和外置驱动。失败不覆盖既有数据。

## 验证边界

- AC-FR-CLI-007-01 由 cli/core/examples/assembly 保证。执行 doctor 及 sql -f examples/sql/quick-start.sql，核对不改安装目录，结果含 id=1 和十进制 10.20。
- AC-FR-CLI-007-02 由 cli/core/examples/assembly 保证。执行默认与指定连接器的 doctor 并检查网络，核对可选缺失告警，指定缺失、冲突或锁不符报错，正常可用，不连库也不下载。
- AC-FR-CLI-007-03 由 cli/core/examples/assembly 保证。验证、解释、执行并按主键逐列比较，再制造主键冲突，核对预检零写入，行数、类型和值一致，冲突明确失败且不重复追加。
- AC-FR-CLI-007-04 由 cli/core/examples/assembly 保证。走正常及异常路径，检查参数、报告、日志、计划、UI 和执行端输出，核对所有观测面无明文，缺失引用提交前失败。

3.5 使用 Scala 2.12 和 JDK 11/17，4.1 使用 Scala 2.13 和 JDK 17/21。构建使用 JDK 17。按各 AC 环境分别留证，未实测组合不推定通过。失败保留原包与脱敏诊断，按变更单 CR-RELEASE-001 回退。
