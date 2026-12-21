# TASK-CONN-005 · 支持离线校验与原子版本切换

需求 FR-CONN-004，设计 TDS-CONN-003，验收 AC-FR-CONN-004-01。

实现提交 eb1e4862016434635c00caf2ecb0f2ba16691a22

离线安装时校验模块、兼容版本、逐文件摘要和 SPI，原子激活，运行快照不变。

双线四组 JDK 进程探针通过。竞争激活只成功一次，切换前中断保留旧指针，运行锁阻止移除，释放后能回退并移除。拒绝路径穿越、绝对路径、链接和重复文件。

前置打包提交 fab6114e06a08af432ada7faa39140641a565a13。使用 JDK 17 执行 ./mvnw -o -pl cli -am package，分别以默认及 1.0.0 的 connector.version 构建 Hive。编译 dev/distribution/PluginProbe.java，类路径含 cli/target/classes 和 cli/target/private/*，依次传入临时目录、release.json、默认包、1.0.0 包和非法 ZIP。3.5.8 使用 JDK 11/17，4.1.2 使用 JDK 17/21。持锁进程模拟在用任务，未模拟断电和网络文件系统。隔离加载另见 TASK-CONN-006。
