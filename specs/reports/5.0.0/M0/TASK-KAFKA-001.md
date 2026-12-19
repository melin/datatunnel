# TASK-KAFKA-001 · FR-KAFKA-001

实现提交 `659ca84a5ffed61a9d7f730f6fc46e3e05431bb0`，设计 TDS-TEST-001。按 [隔离回归说明](../../../../dev/risks/README.md) 运行 `bash dev/risks/run.sh KafkaReplay`。

## 环境与范围

macOS arm64，Spark 3.5.8 / Scala 2.12，JDK 11.0.23、17.0.13。改动包使用 JDK 17 在 43f5629 隔离副本叠加本轮 core、Kafka、JDBC 四个源码文件，`mvn -B -ntp -T 3 -pl assembly -am verify` 使用隔离依赖仓库。18 个模块构建成功，Maven 两项测试通过。包 SHA-256 `402d54afdb76c6966eb51ec1a30c373164a2453cd7287b9107eaca5ec93c3889`。M0.2 快照重放通过，清单仅摘要变化。旧包见 M0.2 清单。

## 预期与结果

主动停流正常返回，目标不可用时向调用方报告真实故障。

Kafka 3.9.2 两条同键 JSON 输入，两个 JDK 均观察到 initial 和 retry 正常停止。向不可达目标发送时根因为 Kafka TimeoutException，等待元数据 5000 ms。

旧包 JDK 17 text 样例主动停止后因空 Dataset 抛出 NullPointerException。改动包在 read 成功返回后退出流分支，未捕获查询异常。BUG-KAFKA-001、TC-KAFKA-001/002。

Spark 4.1 / JDK 17、21 尚无本项目适配构件，均 NOT_RUN。本次只记录本地工程交付，未登记双版本候选发行物或宣告需求验收。
