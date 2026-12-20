---
schemaVersion: '1.0'
id: TC-DEV-007
type: test
title: 纯合并提交追溯
domain: DEV
revision: 1
targetVersion: 1.1.0-dev
status: ACTIVE
verifies:
- AC-TR-DEV-007-01
method: unit
environments:
- host
---

# TC-DEV-007 · 纯合并提交追溯

## 准备与断言

暂存区或历史中出现合并。在仓库根运行 `tools/requirements/ci.sh quality` 中的 G1 回归，使用临时 Git 副本或固定输入。

1. 正常路径核对双亲、首亲在次亲历史中且树等于次亲时，保留中文标题和 Refs 校验，沿历史检查原始提交。
2. 反例核对单亲伪装、额外修改、分叉及多亲不得豁免实现字段。
3. 验证未执行远程写入，保留命令和退出状态。
