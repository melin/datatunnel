# TASK-BUILD-002 · TR-BUILD-002

实现提交 `2d0a466a678bf6d67a38d18023aaffae68020ac5`。设计 `TDS-BUILD-001`。

## 验证

预期为正常校验和构建不改写源码；不合规样本失败并保留原文件。实际结果为两轮 verify 均通过，DistCp 共两项测试每轮全部通过，工作区干净；两轮临时 InvalidLayout.java 均被 Spotless 拒绝，日志定位文件且字节未变。

父工程基线已包含插件路径、Scala testCompile、Surefire 与 JDK 17 模块配置。该任务补充构建说明与检查入口，复核同一构建快照 4bd4330。正常检查未调用 spotless:apply，临时反例仅存在于隔离检出。测试发现的 Jackson 2.12.7 与 Scala 模块冲突已对齐。未在 Spark 4.1 执行。

完整环境、插件版本、发行包与原始日志摘要见 [构建清单](host-build.json)。两轮原始日志位于执行机临时工作目录 `/private/tmp/dt-m01.qTdJVH/dt-build-c5_n65nl/{first,second}`，清理后可通过脚本重新生成。host 证据关联构建清单，不作为生产兼容认证。

另在 cc177e6 隔离检出上使用本次提交的脚本执行 `python3.11 dev/verify-build.py --plugins-only`，通过 --settings 指定测试镜像，--repository 复用首轮缓存。正常 core validate 成功。Spotless 分别拒绝 InvalidLayout.java 和 InvalidLayout.scala，Checkstyle 拒绝 InvalidStyle.java 内的带用户名 TODO。三个样本均定位到文件，插件没有改写样本，清理样本后 Git 工作区干净。日志目录为 `/private/tmp/dt-m01.qTdJVH/dt-build-azjc_3my`。完整双构建与补充反例分别执行。
