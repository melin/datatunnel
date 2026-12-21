---
schemaVersion: '1.0'
id: TC-DOC-006
type: test
title: 可验证示例
domain: DOC
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-DOC-006-01
method: unit
environments:
- host
---

# TC-DOC-006 · 可验证示例

## 准备与断言

读者运行样例。在仓库根运行 `python3.11 -B -m unittest discover dev/docs` 和 `python3.11 -B dev/docs/check.py`，按范围复核页面，使用临时 Git 副本或固定输入。

1. 正常路径核对交付可复现数据、SQL、JSON、核对及清理步骤。
2. 反例核对外部场景未经执行不标通过。
3. 验证未执行远程写入，保留命令和退出状态。
