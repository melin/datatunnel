---
schemaVersion: '1.0'
id: TC-DOC-005
type: test
title: 连接器元数据
domain: DOC
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-DOC-005-01
method: unit
environments:
- host
---

# TC-DOC-005 · 连接器元数据

## 准备与断言

修改注册或参数。在仓库根运行 `python3.11 -B -m unittest discover dev/docs` 和 `python3.11 -B dev/docs/check.py`，按范围复核页面，使用临时 Git 副本或固定输入。

1. 正常路径核对按源码生成参数与双线快照矩阵，保留手写内容。
2. 反例核对缺页或生成区漂移拒绝通过。
3. 验证未执行远程写入，保留命令和退出状态。
