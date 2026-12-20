# dt-req

仅依赖 Python 3.11+。在仓库根执行，任选等价 Python 3.11+ 命令。无需编译 Java 或启动 Spark。

```bash
python3.11 -m venv tools/requirements/.venv
tools/requirements/.venv/bin/python -m pip install -r tools/requirements/requirements.txt
export PATH="$PWD/tools/requirements:$PATH"
dt-req validate
tools/requirements/ci.sh basic
```

## 查询与写入

| 命令 | 效果 |
|---|---|
| `dt-req list --version 5.0.0 --type FR --domain JDBC` | 可叠加 --status 或 --milestone，类型可用前缀或完整类型 |
| `dt-req show FR-JDBC-002` | 原始属性、正文、来源路径和引用者 |
| `dt-req trace TASK-COMMIT-001 --format json` | 返回邻接关系和文件路径。共享设计可能引入相关任务，按 references 判断直接关系 |
| `dt-req impact Q25`、`dt-req impact --changed` | 反向影响和 Git 变更候选，覆盖 HEAD 后的暂存、工作区和未跟踪文件 |
| `dt-req ready TR-BUILD-001`、`dt-req next --milestone M0` | 输出就绪缺口和可执行任务。此轮首次冻结前为空是预期行为 |
| `dt-req verify Q25` | 按来源或需求核对已有记录，返回 AC、方法、环境与结果 |
| `dt-req coverage --version 5.0.0` | 分母为选定范围内的有效对象，缺少分母显示 null。任务按 ID 去重；环境数是必要 AC × 方法 × 适用环境的检查项数 |
| `dt-req release-check 5.0.0` | 发布审查，不改状态，不执行测试 |
| `dt-req generate all` | 重建七类总览。单项为 index、matrix、decisions、packages、coverage、roadmap、report，可附 --version 和 --format md/json/csv |
| `dt-req generate baseline --version 5.0.0` | 生成候选基线 JSON，不覆盖正式基线 |

查询输出可选 `--format json`，默认 YAML。生成命令的 format 控制输出文件。0 表示成功，2 为参数或规格错误，3 为条件未满足。

## 创建草稿

```bash
dt-req new fr --domain JDBC --source Q64 --title "按时间范围分片" --version 5.3.0
dt-req new design --requirement FR-JDBC-002
dt-req new task --requirement FR-JDBC-002 --work-package M4.2
dt-req new test --requirement FR-JDBC-002
```

以上会写文件。另支持 nfr、tr、bug、change。需求未传来源时暂记 PROPOSAL，正式进入研发前补充已登记决策、风险或变更。用例草稿选第一个 AC 作为起点，提交前替换为实际覆盖项。编号按类型与领域最大值递增，排他创建防止覆盖。跨分支冲突按[变更规则](../../specs/governance/change-control.md)协调。

## CI 接入

`ci.sh basic` 校验元数据与引用并运行隔离测试。`ci.sh quality` 还检查已批准要求和已启动任务的准备条件。`ci.sh release 5.0.0` 增加范围和证据门槛。将基础脚本放在已有 CI 的 Python 依赖安装步骤后，质量与发布步骤按治理阶段启用。当前提供独立入口，未配置远程服务。

变更规格后重建总览、5.0 覆盖和候选清单。工具使用 YAML 安全加载并禁止重复键，解析真实 Markdown 标题与围栏。定义见 [schemas](schemas/)，正文模板见 [templates](../../specs/templates/)。详见 [需求工作台](../../specs/README.md)。
