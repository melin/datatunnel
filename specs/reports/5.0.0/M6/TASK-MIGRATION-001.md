# TASK-MIGRATION-001 · TR-MIGRATION-001

实现提交 `4d650aa8f141749a528b0c7840844a94b0abebdf`，设计 TDS-MIGRATION-001。

## 预期

比较结果后仅切换一位写入者，再模拟回退，核对记录旧新状态和目标一致的恢复点。目标部分发布且结果未知，核对冻结切换并保留现场。

## 实测

四组均通过四次执行和一次解析，旧新旧三批键值摘要相同。第四批仅一行时保留最后成功批次 3 并拒绝切换及重放。

按 dev/release/README.md 运行 migration.py。旧包为 dev/compat/matrix.md 对应 M0.2 包，新包见 rc1-local.json。结果摘要 ef760578a3f8620952fd8350c9b1a8997ddb16bb3dbe833634967906f3098af6。实际执行历史 SQL，切换使用本地 SQLite 演练，未在生产切换。
