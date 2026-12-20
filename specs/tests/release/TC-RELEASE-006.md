---
schemaVersion: '1.0'
id: TC-RELEASE-006
type: test
title: 产品版本和标签
domain: RELEASE
revision: 1
targetVersion: 1.1.0-dev
status: ACTIVE
verifies:
- AC-TR-RELEASE-004-01
method: unit
environments:
- host
---

# TC-RELEASE-006 · 产品版本和标签

## 准备与断言

开发、候选与正式版本切换。在仓库根运行 `tools/requirements/ci.sh quality` 中的 G1 回归，使用临时 Git 副本或固定输入。

1. 正常路径核对按产品 SemVer 使用 SNAPSHOT 和带注释的 tag- 前缀，候选序号从 1 开始。
2. 反例核对拒绝版本不符、轻量标签、覆盖或复用已发布标签。
3. 验证未执行远程写入，保留命令和退出状态。
