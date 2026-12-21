---
schemaVersion: '1.0'
id: TC-DOC-004
type: test
title: 连接器指南
domain: DOC
revision: 1
targetVersion: 5.0.0
status: ACTIVE
verifies:
- AC-TR-DOC-004-01
method: unit
environments:
- host
---

# TC-DOC-004 · 连接器指南

## 准备与断言

遍历源码服务。在仓库根运行 `python3.11 -B -m unittest discover dev/docs` 和 `python3.11 -B dev/docs/check.py`，按范围复核页面，使用临时 Git 副本或固定输入。

1. 正常路径核对每个服务独立说明方向、选项、依赖、示例和风险。
2. 反例核对不将 SPI 当作认证。
3. 验证未执行远程写入，保留命令和退出状态。
