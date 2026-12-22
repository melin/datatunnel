# TASK-TEST-011 取消夜间测试

实现 5e11f295602ddc4dfc66d172367374c7fcc46220。按 CR-TEST-001 和 TDS-TEST-004 修订 2 核对 TR-TEST-006 的 AC 01、05。覆盖同仓 PR 及 master 手动候选，保留原始演练记录。

- 预期无定时或手动夜间入口，候选保持 64 项，PR 无外部服务子集 28 项。用 tools/requirements/.venv/bin/python -B -m unittest discover tools/requirements/tests -p test_batch.py 先复现旧工作流存在 schedule，修改后 5 项通过。旧调度输入被拒绝。
- actionlint 核对 integration.yml、frs.yml，ruff 核对修改的 Python，tools/requirements/ci.sh quality 55 项通过。
- 评审确认工作流仅保留 workflow_dispatch 和 workflow_call，手动候选限定 master，不影响用户操作、业务代码、原门禁和已归档记录。远程候选需合入后执行，不将本机或 PR 记录视作远程完整验证。
