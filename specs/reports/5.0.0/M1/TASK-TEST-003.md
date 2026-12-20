# TASK-TEST-003 · TR-TEST-003

实现提交 `2902ba07951c7f7927b4bee2d63bf40993fbd528`，设计 TDS-SPARK-002。

## 预期

独立工作目录和依赖缓存，串行及并行通过，单线失败保留日志并阻断。

## 实测

两种顺序共四次构建成功，每次 DistCp 两项测试通过，类扫描分别为 162911 和 156677。互斥 Profile 退出 1 并保留 build-3.5.log。

见 [日志摘录](build-results.txt) 和 [回放步骤](../../../../dev/spark/README.md)。JDK 17，独立 Maven 本地仓库，共用本机依赖镜像。并行运行 Wrapper clean verify，串行运行 build.sh。工作流检查 YAML、四组参数及 shell 语法。未推送，GitHub 托管环境、全新公网依赖下载与分支保护未验证。

## GitHub Actions 远端复验

[草稿 PR #7](https://github.com/melin/datatunnel/pull/7) 的首次 [Spark 3.5 构建](https://github.com/melin/datatunnel/actions/runs/50564731213/job/156023035272) 在下载 Maven 3.9.16 时出现 wget 失败。修复提交 `302508ba1ff444a6b53603f6232bf52a540e219b` 仅重试发行包下载，保留校验和、编译和测试失败。使用 CI 独立设置优先访问 Central，记录下载来源。另一次本地空仓库验证遇到 Central TLS 握手失败，未用本地镜像结果替代远端测试。

预期两个构建和四个运行组合全部成功，任一步失败阻断汇总。通过推送触发 [Spark core](https://github.com/melin/datatunnel/actions/runs/50565127818) 和 [FRS](https://github.com/melin/datatunnel/actions/runs/50565127823)。GitHub PR 显示 9/9 成功。两次 build.sh 均通过，verify.sh 的 3.5 + 11/17 分别用时 54/40 秒，4.1 + 17/21 分别用时 48/45 秒，matrix-check 通过，FRS 通过。另执行 `python3.11 -B -m unittest discover dev/spark` 验证瞬时错误恢复、失败上限、校验和错误及实际构建失败不重试。

范围为该 PR 版本的 GitHub 托管 Linux 单机验证，不覆盖后续 M2 改动和多节点部署。未更改分支保护。
