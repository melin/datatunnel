---
schemaVersion: '1.0'
id: TC-DOC-001
type: test
title: 首页与历史迁移
domain: DOC
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-DOC-001-01
method: unit
environments:
- host
---

# TC-DOC-001 · 首页与历史迁移

## 准备与断言

用户从仓库进入。在仓库根运行 `python3.11 -B -m unittest discover dev/docs` 和 `python3.11 -B dev/docs/check.py`，按范围复核页面，使用临时 Git 副本或固定输入。

1. 正常路径核对首页导航到当前版本，历史声明和回放不变。
2. 反例核对不保留旧版用户入口。
3. 验证未执行远程写入，保留命令和退出状态。
