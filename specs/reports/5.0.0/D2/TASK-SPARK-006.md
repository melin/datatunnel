# TASK-SPARK-006 · 预检外置运行时并通过官方入口提交

需求 TR-SPARK-005，设计 TDS-SPARK-003，验收 AC-TR-SPARK-005-01。

实现提交 5b71d5e66dbad3b7446c3c95f9476db8f588d216

预期兼容运行线通过，错配、缺失 API、重复核心和覆盖入口均拒绝。

本机 3.5.8/2.12.18 的 JDK 11、17 与 4.1.2/2.13.17 的 JDK 17、21 以 spark-submit 提交 local[2] 并通过插件清点及负向探针。

在 SHA-256 核对后的 Spark bin、jars 上设置 JAVA_HOME、SPARK_HOME，执行 `bash dev/distribution/spark-probe.sh <展开目录>`。探针在暂存树加入独立编译的 CLI，发起一次实际进程并核对返回状态。隔离副本模拟补丁后缀、异线 Scala、重复核心、移除 SQL JAR、覆盖入口。补丁模拟仅验证策略分支，不表示认证了额外版本。

评审修复对 4.1 内嵌 Connect REPL 的错误重复类判断。预检覆盖所需 ABI 子集，未验证厂商发行版、集群或第三方插件。打包后的完整 CLI 在后续任务回放。
