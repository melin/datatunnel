---
schemaVersion: '1.0'
id: TC-DOC-002
type: test
title: 构建与安装
domain: DOC
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-DOC-002-01
method: unit
environments:
- host
---

# TC-DOC-002 · 构建与安装

## 准备与断言

选择 Spark 运行线。在仓库根运行 `python3.11 -B -m unittest discover dev/docs` 和 `python3.11 -B dev/docs/check.py`，按范围复核页面，使用临时 Git 副本或固定输入。

1. 正常路径核对可分线构建、校验并安装。
2. 反例核对禁止混用 Scala 包或宣称已发布。
3. 验证未执行远程写入，保留命令和退出状态。
