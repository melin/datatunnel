# TASK-RELEASE-005 · TR-RELEASE-003

工作流实现 `ef41c7e095f0dffd1d54e10bb32b0e6c3315b80e`，设计 TDS-RELEASE-003。预期同一提交生成两套构件并由 GitHub Actions 汇总，失败时不产生可用候选集合。

按 [构建指南](../../../../dev/release/README.md) 执行 `python3.11 -B dev/release/test_collect.py BUILD35 BUILD41 COMMIT`。f82d2e3c 和 e0617069 的本地双包均通过。副本缺构建、提交不符、日志缺少成功标记、许可证或 ZIP 损坏、摘要文件损坏均被拒绝。输出目录和 SHA256SUMS 仅包含声明的项目构件，外部依赖由安装方准备。

远程 Actions 触发、上传、下载和复验尚未执行。当前任务保持 IN_PROGRESS，不签署 TC-RELEASE-005。
