# 标准发行验证

[工作流](../../.github/workflows/distribution.yml)每条线以 JDK 17 执行一次完整 package。构建容器内核对当前提交、运行线、校验值和文件清单。3.5 线的 examples 模块使用 Kotlin，构建容器通过 `-Dkotlin.compiler.daemon=false` 在 Maven 进程中编译，避免 strace 在打包结束后等待守护进程。运行容器断网，仅接收归档、摘要、README、回放脚本、独立 H2 和 Spark JVM 运行文件。容器检查解释器并用 strace 跟踪子进程。原始参数日志不上传。最终步骤核对四个组合、同一提交和每条线两个 JDK 的同一归档摘要。

## 本地复查

使用干净检出、JDK 17 和对应 SPARK_HOME。H2_JAR 指向另行准备的 H2 2.3.232。运行时按 3.5 的 JDK 11/17 和 4.1 的 JDK 17/21 分别复查。切换运行线前清理构建目录。

```bash
./mvnw clean package -Pspark-3.5
bash dev/distribution/check-package.sh 3.5
bash dev/distribution/first-run.sh assembly/target README.md
bash dev/distribution/smoke.sh assembly/target/datatunnel-*.tar.gz "$H2_JAR"
```

首次使用检查只执行 README 中的 Bash 命令。smoke.sh 会在临时目录移走校验文件、放入重复驱动、伪造错误锁，再将安装目录设为只读，回放 SQL、转换、预检、H2 同步和故障。验收依据包括实际表内容，不能把 validate 成功当作权限证明。

## 协议差分

OLD 指向按同版本生成的内部 bundle，NEW 指向已解压的用户标准包。将相同的 H2 JAR 放入 NEW/drivers。以下回归另需内部开发环境。身份测试只在新建的临时目录模拟旧版安装布局。

```bash
python3.11 -B dev/distribution/differential.py "$OLD" "$NEW"
python3.11 -B dev/distribution/identity.py "$OLD" "$NEW"
bash dev/distribution/protocol.sh "$NEW"
bash dev/distribution/spark-probe.sh "$NEW"
```

使用另一个已预热两线依赖的临时检出运行 `bash dev/distribution/offline.sh`，核对原地切线。上述检查只提供研发验证，不授权发布或宣称集群、外部数据库已通过。

## D2-C 证据

运行容器在每个检查成功后写入独立记录。最后一项由 strace 审计通过后写入。每条记录绑定 revision、Spark 线、实际 JDK 主版本、标准包 SHA256、用例和状态。汇总端独立下载两份构建包，核对包内版本、实际字节和四组各七条记录。缺失、重复、额外、失败、陈旧或错配均不输出 verified。README 变动走完整矩阵，merge-gate 同时要求 Spark、候选和标准包各自的任务与证据成功。

本机可用 `bash dev/distribution/standalone.sh HOME HIVE_ZIP VERSION` 启动临时 Master 与 Worker，使用 SPARK_HOME 和 JAVA_HOME 选择运行线。YARN 控制测试使用替身，真实队列、外部连接器和性能基准独立验收。汇总脚本只在开发机和 CI 宿主运行，使用者不需安装解释器。
