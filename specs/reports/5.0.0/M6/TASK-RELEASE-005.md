# TASK-RELEASE-005 · TR-RELEASE-003

工作流实现 `ef41c7e095f0dffd1d54e10bb32b0e6c3315b80e`，设计 TDS-RELEASE-003。预期同一提交生成两套构件并由 GitHub Actions 汇总，失败时不产生可用候选集合。

按 [构建指南](../../../../dev/release/README.md) 执行 `python3.11 -B dev/release/test_collect.py BUILD35 BUILD41 COMMIT`。f82d2e3c 和 e0617069 的本地双包均通过。副本缺构建、提交不符、日志缺少成功标记、许可证或 ZIP 损坏、摘要文件损坏均被拒绝。输出目录和 SHA256SUMS 仅包含声明的项目构件，外部依赖由安装方准备。

## 远程构建与下载复验

[草稿 PR #12](https://github.com/melin/datatunnel/pull/12) 基于 M5，头提交为 `275182aac2a8eba33bd43f84003c30ba7093dde7`。12 项检查全部通过，包括 [FRS](https://github.com/melin/datatunnel/actions/runs/50587067197)、GitGuardian、[Spark 双线构建和四环境运行矩阵](https://github.com/melin/datatunnel/actions/runs/50587067163) 及 [候选构建和汇总](https://github.com/melin/datatunnel/actions/runs/50587067246)。

候选工作流使用 Ubuntu 和 JDK 17，按头提交构建。下载的 [汇总 ZIP](https://github.com/melin/datatunnel/actions/runs/50587067246/artifacts/17350301725) 共 2,931,928 字节，保留期 7 天。实测 SHA-256 为 `4f30ef3fa69aa22e7372ab2191d0086eb39159f0871ab87a835d768aa732f401`，与 GitHub 展示值一致。

解压到空目录 OUT 后，执行下列命令均返回 0。重算的两条线清单和日志摘要与[远程锁文件](actions-lock.json)逐字节一致。

```sh
REV=275182aac2a8eba33bd43f84003c30ba7093dde7
python3.11 -B dev/release/collect.py "$OUT" "$REV" > "$OUT/recomputed.json"
diff "$OUT/lock.json" "$OUT/recomputed.json"
python3.11 -B dev/release/test_collect.py "$OUT/3.5" "$OUT/4.1" "$REV"
```

逐项比对运行包和连接器 ZIP 内的文件与 release.json。Spark 3.5.8 / Scala 2.12.18 包含 10 个连接器 JAR，Spark 4.1.2 / Scala 2.13.17 包含 6 个。每套运行包含 12 个文件，内嵌 SDK 与同线 Maven JAR 摘要一致。两线 SDK 5.0.0-SNAPSHOT 的类、POM 与坐标一致，Apache-2.0 许可校验通过。

下载副本重复上述异常测试均按预期拒绝。另在临时副本以 4.1 的连接器 ZIP 覆盖 3.5 的同类文件，保留原清单，汇总抛出 `artifact checksum or inventory`。副本已回收，未改动下载原件。

本次由 pull_request 触发。workflow_dispatch 尚未实测，异常注入在本地副本执行。Spark core 作业单独构建运行包，四环境结果不计作该 ZIP 的正式验收。保留本地演练基线，不签署 TC-RELEASE-005，未打标签或发布。Actions 提示 Node.js 20 和 setup-java@v4 弃用，后续需升级验证。
