# TASK-DEV-009 · 统一合并门禁

TR-DEV-008 / TDS-DEV-004 / AC-TR-DEV-008-01 / TC-DEV-008

实现提交 `fc44d5fc13b6eb12890fb13a968445a53c5b3239`，本机验证快照 `a2ac5d4fc5e478fef1a3380c33c9562e512c3759`。执行 `tools/requirements/ci.sh quality`，37 项通过。另执行 `tools/requirements/dt-req commit-check --range 1030a6c4..a2ac5d4fc5e478fef1a3380c33c9562e512c3759`，5 个提交通过。

预期为FRS 必跑，只有明确文档范围允许跳过 Spark，完整路径执行双 Spark 四环境及候选汇总。依赖失败、取消、意外跳过、未知计划必须阻断。

文档和完整计划的状态组合测试通过，取消、意外跳过及缺失证明被拒绝，actionlint 静态检查通过。

仅计 host 单元验证。远程操作、真实发行、第三方环境不在本证据内。未修改产品范围或 M5 阻塞记录。
