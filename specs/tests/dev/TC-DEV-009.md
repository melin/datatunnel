---
schemaVersion: '1.0'
id: TC-DEV-009
type: test
title: 补丁回移与紧急修复
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
status: ACTIVE
verifies:
- AC-TR-DEV-009-01
method: unit
environments:
- host
---

# TC-DEV-009 · 补丁回移与紧急修复

## 准备与断言

已批准的主干修复或紧急生产缺陷。在仓库根运行 `tools/requirements/ci.sh quality` 中的 G1 回归，使用临时 Git 副本或固定输入。

1. 正常路径核对回移使用 cherry-pick -x 并保留 FRS 和原提交，紧急补丁从受影响版本单独建 PR 并向主干同步。
2. 反例核对拒绝无来源的回移或整条主干合入维护分支。
3. 验证未执行远程写入，保留命令和退出状态。
