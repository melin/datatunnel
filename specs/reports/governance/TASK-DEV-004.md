# TASK-DEV-004 · TR-DEV-004

实现提交 `028de7e907d0addd03402e328e530b5872d04140`。设计 `TDS-DEV-001`。

## 验证

预期为本地钩子拒绝错误提交并接入 CI。实际结果为实际钩子对无 ID 消息返回非零，有效提交通过。

逐个 `sh -n` 检查 .githooks 和安装脚本，复核仓库级 core.hooksPath，解析 .github/workflows/frs.yml 并检查只读权限。GitHub Actions 远端执行 NOT_RUN，未推送。
