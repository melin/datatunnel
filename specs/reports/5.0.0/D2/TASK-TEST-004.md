# TASK-TEST-004 · 发行门禁

需求 TR-TEST-004，设计 TDS-TEST-002，验收 AC-TR-TEST-004-01。

实现提交 9cfdea82126c640b5020d310a72acf0f4ab08c65

两条 Spark 线各由 JDK 17 构建一次，每条线的两个 JDK 回放同一归档。无 Python 进程，缺件与缺失验证结果阻止合并。

本地四个断网容器均通过 README 首跑、CLI、SQL、外置 H2 数据核对和缺件拒绝。远端验证见下。

## 本地复核

- 运行 python3.11 -B dev/docs/generate.py、python3.11 -B dev/docs/check.py 和 python3.11 -B -m unittest discover dev/docs，102 页、1029 个本地链接、38 个服务、85 个 SQL 文件、9 项测试。python3.11 -B -m unittest discover dev/compat 另通过 5 项。开发工具不进入用户包。
- tools/requirements/ci.sh quality 包含门禁回归。评审了工作流依赖、归档摘要、运行线、提交身份与失败处理。根 README 和用户命令页触发完整矩阵。
- 本地将前置任务生成的归档、摘要、H2 2.3.232、README 和检查脚本放在 /input，只读挂载外部 Spark。使用 docker run --rm --network none 和 eclipse-temurin 的 JDK jammy 镜像执行 bash /input/isolated.sh runtime。Spark 3.5.8 用 JDK 11/17，4.1.2 用 17/21。无源码和 Maven 缓存，检查 SQL 结果、预检无写入、四行 H2 数据和提交未知时只尝试一次。
- 本机 ARM 完整镜像构建遇到 Ubuntu 软件源下载错误。上述四组基础镜像回放仅验证无解释器环境，完整构建与进程树审计以 GitHub Actions 为准。
- 在仅额外安装 strace 的临时 ARM JDK 11 镜像中，用相同入口和只读数据重放 3.5。README 用时 140 秒，完整回放成功，进程审计未发现 Python 调用。另运行 python3.11 -B -m unittest discover dev/spark，3 项通过。

## 远程验证

- [初次运行](https://github.com/melin/datatunnel/actions/runs/50720548895) 对应 066a9c60355073d601b6ddd7b6ec0a34192855de。3.5 输出归档身份和摘要校验结果后，strace 仍在等待后台进程，已请求取消这次被取代的运行，不计通过。仅此运行线引入 examples。JDK 17 下执行 ./mvnw -o -B -ntp -Pspark-3.5 -pl examples -am clean package，观察到编译后 KotlinCompileDaemon 仍存活。重复相同命令加 -Dkotlin.compiler.daemon=false，编译和测试成功且未创建新守护进程。调整限于隔离构建，未跳过示例或审计。
- [修复后运行](https://github.com/melin/datatunnel/actions/runs/50722318440) 对应 9cfdea82126c640b5020d310a72acf0f4ab08c65。[PR #15](https://github.com/melin/datatunnel/pull/15) 显示 20/20 通过。双线隔离构建、四组断网回放、同线归档摘要与版本核对均成功，原有 Spark 矩阵、候选汇总和 merge-gate 同时通过。

## 边界

本任务只交付 D2-A。结果限于上述 JDK、Spark 版本和本地模式 H2，不推定集群、外部数据库或云服务可用。源码、驱动和外部 Spark 下载依赖上游可用性。未发布，不替代发行验收。
