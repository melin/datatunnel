---
schemaVersion: '1.0'
id: TC-DEV-006
type: test
title: 分支生命周期
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
status: ACTIVE
verifies:
- AC-TR-DEV-006-01
method: unit
environments:
- host
---

# TC-DEV-006 · 分支生命周期

## 准备与断言

主干切换和短分支清理。在仓库根运行 `tools/requirements/ci.sh quality` 中的 G1 回归，使用临时 Git 副本或固定输入。

1. 正常路径核对保留旧主干，仅允许删除已合入且无依赖的指定短分支。
2. 反例核对存在独有提交、脏工作树或主干验证未通过时拒绝清理。
3. 验证未执行远程写入，保留命令和退出状态。
