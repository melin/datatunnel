# TASK-DEV-008 · 纯合并提交追溯

TR-DEV-007 / TDS-DEV-003 / AC-TR-DEV-007-01 / TC-DEV-007

实现提交 `2200cc0729892d7a0a9488ffc3fc48011301345e`，本机验证快照 `a2ac5d4fc5e478fef1a3380c33c9562e512c3759`。执行 `tools/requirements/ci.sh quality`，37 项通过。另执行 `tools/requirements/dt-req commit-check --range 1030a6c4..a2ac5d4fc5e478fef1a3380c33c9562e512c3759`，5 个提交通过。

预期为双亲、首亲在次亲历史中且树等于次亲时，保留中文标题和 Refs 校验，沿历史检查原始提交。单亲伪装、额外修改、分叉及多亲不得豁免实现字段。

真实临时仓库的索引与历史均通过。额外文件改动、无效引用及缺失 Refs 被拒绝。

仅计 host 单元验证。远程操作、真实发行、第三方环境不在本证据内。未修改产品范围或 M5 阻塞记录。
