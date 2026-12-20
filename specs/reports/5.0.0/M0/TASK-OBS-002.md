# TASK-OBS-002 · FR-OBS-001

实现提交 `1f30b54d45bcae19a48734941960087aecde7eb2`，设计 TDS-TEST-001。按 [隔离回归说明](../../../../dev/risks/README.md) 运行 `bash dev/risks/run.sh Metrics`。

## 环境与范围

macOS arm64，Spark 3.5.8 / Scala 2.12，JDK 11.0.23、17.0.13。改动包使用 JDK 17 在 43f5629 隔离副本叠加本轮 core、Kafka、JDBC 四个源码文件，`mvn -B -ntp -T 3 -pl assembly -am verify` 使用隔离依赖仓库。18 个模块构建成功，Maven 两项测试通过。包 SHA-256 `402d54afdb76c6966eb51ec1a30c373164a2453cd7287b9107eaca5ec93c3889`。M0.2 快照重放通过，清单仅摘要变化。旧包见 M0.2 清单。

## 预期与结果

复现 R04 并比对 Listener 与命令输出。

3、11 行视图串行作业关联 execution 4、8，并发作业关联 14、15，次序随线程变化。每次执行仅输出 execution metrics:[]，提交数未知。

旧包 JDK 17 与改动包 JDK 11/17 均复现。TC-OBS-001 未通过。printMetrics 没有把 map 放入列表，见 BUG-OBS-001。改动包 JDK 11 首次并发在打印前遇到临时视图重名，见 BUG-OBS-002。原样重跑四次命令均完成且都是空数组。M2.3 需验证归属和读取指标。

Spark 4.1 / JDK 17、21 尚无本项目适配构件，均 NOT_RUN。本次只记录本地工程交付，未登记双版本候选发行物或宣告需求验收。
