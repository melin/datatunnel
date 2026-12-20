---
schemaVersion: '1.0'
id: TC-DEV-010
type: test
title: Codex 研发授权
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
status: ACTIVE
verifies:
- AC-TR-DEV-010-01
method: unit
environments:
- host
---

# TC-DEV-010 · Codex 研发授权

## 准备与断言

已批准的工作包进入开发。在仓库根运行 `tools/requirements/ci.sh quality` 中的 G1 回归，使用临时 Git 副本或固定输入。

1. 正常路径核对允许推送需求分支和创建草稿 PR，合并、保护设置和正式发行按专项授权。
2. 反例核对不得扩大到未授权分支、其他仓库或生产环境。
3. 验证未执行远程写入，保留命令和退出状态。
