# TASK-BUILD-006 · 限定厂商仓库并检查离线双线往返

需求 TR-BUILD-005，设计 TDS-BUILD-004，验收 AC-TR-BUILD-005-01, AC-TR-BUILD-005-02, AC-TR-BUILD-005-03。

实现提交 3ba58719102ba20fff4f34962f46e3ef55d9248d

预期 package 无须测试报告，离线切换无交叉污染，完整 verify 与独立 SDK 消费者可运行。

JDK 17 同一隔离检出离线 3.5、4.1、3.5 往返跳测打包及校验通过，独立 SDK 离线编译成功，移除临时仓库的 SDK JAR 后报缺失坐标。

使用已预热的 Wrapper 和镜像缓存运行 `bash dev/distribution/offline.sh`，每次 clean 后校验全量文件及二进制后缀。使用 `./mvnw -o -f sdk/pom.xml clean install`，通过 maven.repo.local 和 maven.repo.local.tail 隔离写入，用独立工程引用 5.0.0-SNAPSHOT 的 JobJson 并通过 compiler:3.15.0:compile。删除反例仅在临时仓库执行。

评审确认仓库范围限定在需要它们的模块，默认 Central 优先。Maven 离线模式不代表操作系统级断网，未验证每种企业代理或远端缓存。未发布。

默认 Spark 3.5 执行 `./mvnw -o clean verify` 成功，确认存在实际运行的测试。
