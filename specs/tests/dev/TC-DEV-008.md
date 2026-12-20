---
schemaVersion: '1.0'
id: TC-DEV-008
type: test
title: 统一合并门禁
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
status: ACTIVE
verifies:
- AC-TR-DEV-008-01
method: unit
environments:
- host
---

# TC-DEV-008 · 统一合并门禁

## 准备与断言

PR、主干更新或手动验证。在仓库根运行 `tools/requirements/ci.sh quality` 中的 G1 回归，使用临时 Git 副本或固定输入。

1. 正常路径核对FRS 必跑，只有明确文档范围允许跳过 Spark，完整路径执行双 Spark 四环境及候选汇总。
2. 反例核对依赖失败、取消、意外跳过、未知计划必须阻断。
3. 验证未执行远程写入，保留命令和退出状态。
