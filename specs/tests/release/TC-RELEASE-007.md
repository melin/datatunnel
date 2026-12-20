---
schemaVersion: '1.0'
id: TC-RELEASE-007
type: test
title: 版本支持与构件推广
domain: RELEASE
revision: 1
targetVersion: 1.1.0-dev
status: ACTIVE
verifies:
- AC-TR-RELEASE-005-01
method: unit
environments:
- host
---

# TC-RELEASE-007 · 版本支持与构件推广

## 准备与断言

已冻结候选集合待推广。在仓库根运行 `tools/requirements/ci.sh quality` 中的 G1 回归，使用临时 Git 副本或固定输入。

1. 正常路径核对按大版本区分活跃、维护、安全和停止支持，GA 与候选绑定同一提交和双线构件摘要。
2. 反例核对拒绝 SNAPSHOT、缺失版本线、摘要或提交改变的推广。
3. 验证未执行远程写入，保留命令和退出状态。
