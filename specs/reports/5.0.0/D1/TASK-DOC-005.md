# TASK-DOC-005 · 连接器元数据

TR-DOC-005 / TDS-DOC-005 / AC-TR-DOC-005-01 / TC-DOC-005

实现提交 `cad9f38ed917f54f653cf085261a18a7b5092bc4`，最终复核 `d0671d8b2c7e0480e84baabec5e5eca072e3612c`。运行 `python3.11 -B dev/docs/generate.py --check`、`python3.11 -B dev/docs/check.py` 与 `python3.11 -B -m unittest discover dev/docs`。

预期为按源码生成参数与双线快照矩阵，保留手写内容。缺页或生成区漂移拒绝通过。

71 组服务方向与实现覆盖，生成器复跑无差异。重复标记和漂移负例通过。

[本地报告](README.md) · [未验证环境与风险](known-limitations.md)。保留既有发行身份，远端验证独立执行。
