---
schemaVersion: '1.0'
id: TASK-CLI-008
type: task
title: 本地首跑、驱动诊断与凭据保护
domain: CLI
revision: 1
targetVersion: 5.0.0
status: DONE
size: M
requirements:
- FR-CLI-007
designs:
- TDS-CLI-007
criteria:
- AC-FR-CLI-007-01
- AC-FR-CLI-007-02
- AC-FR-CLI-007-03
- AC-FR-CLI-007-04
dependsOn:
- TASK-CLI-007
workPackage: D2.6
milestone: D2
components:
- cli
- core
- examples
- assembly
verification:
- end-to-end
- integration
completion:
  commit: b596fe25ae534208373571c7885f01d3b6175dc2
  report: specs/reports/5.0.0/D2/TASK-CLI-008.md
  expected: 预期标准包只读运行 SQL 与 H2，缺失、重复和篡改驱动可诊断，凭据不回显且不重复写入。
  actual: 双线四组合执行文件 SQL 得到 id=1、amount=10.20 和转换值 1020.00，H2 源与目标四行含空值和小数，按键逐列一致，主键冲突后结果不变。
---

# TASK-CLI-008 · 本地首跑、驱动诊断与凭据保护

## D2-A 交付

从外置驱动目录读取版本与可选锁，按连接器筛选。doctor 只检查本地类和清单。SQL 文件交 SqlApplication 在单会话执行；绑定只在需要时解析。H2 使用隔离目录和外置驱动。失败不覆盖既有数据。

## 回归

- A09 文件首跑。执行 doctor 及 sql -f examples/sql/quick-start.sql。预期不改安装目录，结果含 id=1 和十进制 10.20。
- A14 驱动诊断。执行默认与指定连接器的 doctor 并检查网络。预期可选缺失告警，指定缺失、冲突或锁不符报错，正常可用，不连库也不下载。
- A15 本地同步。验证、解释、执行并按主键逐列比较，再制造主键冲突。预期预检零写入，行数、类型和值一致，冲突明确失败且不重复追加。
- A16 基础脱敏。走正常及异常路径，检查参数、报告、日志、计划、UI 和执行端输出。预期所有观测面无明文，缺失引用提交前失败。
