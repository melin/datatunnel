---
schemaVersion: '1.0'
id: TC-DOC-008
type: test
title: 研发文档同步
domain: DOC
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-DOC-008-01
method: unit
environments:
- host
---

# TC-DOC-008 · 研发文档同步

## 准备与断言

开发与评审用户可见改动。在仓库根运行 `python3.11 -B -m unittest discover dev/docs` 和 `python3.11 -B dev/docs/check.py`，按范围复核页面，使用临时 Git 副本或固定输入。

1. 正常路径核对研发约定和完成定义要求同步文档与验证。
2. 反例核对禁止仅刷新日期代替验证。
3. 验证未执行远程写入，保留命令和退出状态。
