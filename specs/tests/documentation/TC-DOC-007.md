---
schemaVersion: '1.0'
id: TC-DOC-007
type: test
title: 文档质量门禁
domain: DOC
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-DOC-007-01
method: unit
environments:
- host
---

# TC-DOC-007 · 文档质量门禁

## 准备与断言

PR 修改文档或示例。在仓库根运行 `python3.11 -B -m unittest discover dev/docs` 和 `python3.11 -B dev/docs/check.py`，按范围复核页面，使用临时 Git 副本或固定输入。

1. 正常路径核对检查链接、样例和生成一致性，执行相关矩阵。
2. 反例核对断链、漂移或敏感字面量阻断。
3. 验证未执行远程写入，保留命令和退出状态。
