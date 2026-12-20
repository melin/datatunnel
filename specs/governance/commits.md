# Git 提交和任务记录

从 7db6d86 之后的提交开始执行。克隆后在根目录运行 `tools/requirements/install-hooks.sh`，仅修改本仓库配置。已有自定义钩子时先保留原入口，按提示串联。若安装前没有自定义配置，恢复时使用 `git config --local --unset core.hooksPath`。CI 需要完整历史。

```text
build(maven): [TR-BUILD-001] 统一父工程版本

Refs: TR-BUILD-001
Design: TDS-BUILD-001
Task: TASK-BUILD-001
AC: AC-TR-BUILD-001-01, AC-TR-BUILD-001-02
```

标题使用中文摘要和主需求。类型可用 feat、fix、refactor、perf、test、build、ci、docs、chore、merge、revert。Refs 包含全部相关需求，多个 ID 用逗号分隔。文档创建需求时可在同次提交引用。实现提交还需已就绪任务及相关设计、AC。合并和回退也需编辑消息，回退保留原需求。撤销需求优先保留记录及其历史编号。超过 20 个文件或约 800 行手写变更时复核拆分，生成物单独统计。

```sh
req=tools/requirements/dt-req
$req progress --milestone M0
$req ready TASK-BUILD-001
$req task start TASK-BUILD-001
$req commit-check --staged
$req commit-check --message-file .git/COMMIT_EDITMSG
$req commit-check --range 7db6d86..HEAD
```

`start` 对 TODO 先核对就绪条件，也可显式执行 `task ready`。`block --reason` 和 `unblock` 保留原阶段。送审使用 `task review`，发现问题使用 `task rework` 退回开发。以上动作均在动作名后传入 TASK ID。测试、实现和评审完成后提交，再写入 `specs/reports/` 下的报告，包含完整实现提交哈希和任务 ID。

```sh
$req task complete TASK-BUILD-001 --commit "$sha" --report "$report" \
  --expected "$expected" --actual "$actual"
$req generate all
$req generate coverage --version 5.0.0
$req generate baseline --version 5.0.0
tools/requirements/ci.sh quality
```

完成记录另作追溯提交，不递归创建记录。工具校验关联、祖先和报告存在性。评审仍需核对实测内容、任务范围和未验证环境。候选基线不代替批准发布。治理使用独立版本 `1.0.0-dev` 和阶段 `DEV`，产品指标按 `--version 5.0.0` 查询。

## 纯合并

使用 `merge(dev): [TR-DEV-006] 汇总主干研发成果` 和单独的 `Refs: TR-DEV-006`。仅当两个父提交不同、第一父提交是第二父提交的祖先且最终树与第二父提交完全相同时，沿原始历史核对实现字段。标题、需求有效性与完成记录仍须通过。索引检查使用 MERGE_HEAD，PR 与推送按完整引入范围检查。分叉、额外改动和多亲合并按常规提交校验。不要用默认 GitHub 合并标题。
