---
schemaVersion: '1.0'
id: TC-DOC-003
type: test
title: 作业与语法手册
domain: DOC
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-DOC-003-01
method: unit
environments:
- host
---

# TC-DOC-003 · 作业与语法手册

## 准备与断言

用户选择执行入口。在仓库根运行 `python3.11 -B -m unittest discover dev/docs` 和 `python3.11 -B dev/docs/check.py`，按范围复核页面，使用临时 Git 副本或固定输入。

1. 正常路径核对分开说明两类 SQL、JSON、CLI 和 SDK。
2. 反例核对不能把预检当作执行。
3. 验证未执行远程写入，保留命令和退出状态。
