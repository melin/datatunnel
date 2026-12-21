# 分支、合并与版本管理

## 开发边界

[批准记录](../../docs/planning/branch-decisions.md) 对应 G1。master 开发最新产品大版本，双 Spark 共用主干。日常从最新主干创建 codex/FR-JDBC-006-topic 或 fix/FR-JDBC-006-topic 等短分支，里程碑通过 FRS 与 GitHub Milestone 跟踪。所有提交遵守[提交规范](commits.md)。

新大版本启动前，从上一大版本已核实的稳定点创建 branch-N.x，一条大版本维护线。维护线仅接收正确性、安全、兼容、性能回退修复和必要文档。当前大版本活跃开发，上一代常规维护，再上一代只修严重安全和数据正确性问题，更早停止支持。此规则从 5.x 起算。branch-3.1 至 branch-3.5 和 branch-legacy 归档，仅按专项决策维护，不补加新体系或覆盖历史。

## 合并步骤

1. 对照两端 SHA 和提交列表，保留干净工作树。在隔离工作树以目标 SHA 为起点执行 `git merge --no-ff --no-commit HEAD_SHA`，使用合规消息显式提交。执行 `tools/requirements/dt-req commit-check --range BASE_SHA..HEAD` 和 `tools/requirements/ci.sh quality`。冲突或引用变化时保留诊断，重新规划。
2. 校验最新 PR 的 merge-gate。仅修改 docs 下不涉及运行入口的普通 Markdown 时执行 FRS 和文档静态检查。根 README.md、docs/getting-started、docs/deployment、docs/user-guide、docs/examples、docs/sql 和 docs/connectors 下的页面、示例文件与生成器修改触发完整矩阵。完整矩阵包含 Spark、候选构建和无 Python 发行回放，三项均须成功并提供终态证据。其他变化保守执行完整矩阵，含候选上传和下载。外部 fork 不能在本仓库生成候选，需维护者核实后在同仓短分支验证。真实 Connector、性能、安装按影响和发行要求另查报告，禁止用门禁代替发行验收。
3. 仅在专项授权下使用 Merge Commit。master 和未来 branch-5.x 要求 PR、解决讨论、分支最新、merge-gate，禁止删除和强推，不强制其他人评审或线性历史。历史归档仅保护删除和强推。先验证检查名再启用强制规则。
4. 复核主干实际合并提交和 CI。失败暂停清理及后续合并，开最小修复 PR。整体回退可能移除治理工具，须先预演保留治理的回退方案并另获批准，禁止重写历史。

## 只读检查

下文工具路径为 `tools/requirements/.venv/bin/python tools/requirements/branch.py`。参数中的远程事实必须先从 GitHub 独立核实，工具不授予操作权限。

- 清理前切回最新主干，核对目标 SHA、原 PR 已合并或汇总归档、目标检查全绿、无开放依赖、报告已保存、本地与远端分支头一致。对批准清单或 Codex 自建短分支运行 `cleanup NAME TARGET_SHA --integrated --green --no-dependents`。核对输出后使用指定原 SHA 的删除租约，失败则停止。仅用安全删除清理本地。其他工作树有未提交内容时保留对应分支。
- 优先在 master 修复，从目标维护线建独立短分支，执行 `git cherry-pick -x SOURCE` 后运行 `backport SOURCE HEAD`。保留 FRS ID，分别执行目标版本测试、独立 PR 与证据归档。禁止把整个 master 合回维护线。冲突时复核补丁，必要时取消回移。
- 严重数据丢失、错误覆盖、关键任务不可用和严重安全问题允许从受影响维护分支或正式 Tag 起 hotfix/FR-COMMIT-003-topic。记录 FRS、受影响版本、复现、修复、回归和回滚，先修受影响版本，再同步 master。紧急发布仍需批准。

## 版本冻结

产品独立遵循 SemVer。破坏性变化升主版本，兼容功能升次版本，兼容修复升补丁版本。开发用 5.0.0-SNAPSHOT，冻结时 Maven 固定 5.0.0，发布后独立提交进入下一开发版本。标签按 tag-5.0.0-alpha1、tag-5.0.0-beta1、tag-5.0.0-rc1、tag-5.0.0 顺序使用 Annotated Tag。先核实远端没有同名标签，执行 `tag 5.0.0 tag-5.0.0-rc1 --annotated` 检查计划。专项批准后才能创建，创建后核对对象类型和目标提交，不得覆盖、移动或重用。

执行 `promote 5.0.0 RC_DIR GA_DIR` 复验两个目录的双线清单、提交和摘要。GA 使用已验收的同一份构件，不重新构建。失败修复后递增 RC 序号重新验收。另行核对 dt-release、签名、许可及发布批准。检查工具本身不会打标签或发布。
