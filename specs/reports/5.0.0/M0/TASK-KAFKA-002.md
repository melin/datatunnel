# TASK-KAFKA-002 · FR-KAFKA-002

实现提交 `659ca84a5ffed61a9d7f730f6fc46e3e05431bb0`，设计 TDS-TEST-001。按 [隔离回归说明](../../../../dev/risks/README.md) 运行 `bash dev/risks/run.sh KafkaReplay` 和 `bash dev/risks/run.sh IcebergReplay`。

## 环境与范围

macOS arm64，Spark 3.5.8 / Scala 2.12，JDK 11.0.23、17.0.13。改动包使用 JDK 17 在 43f5629 隔离副本叠加本轮 core、Kafka、JDBC 四个源码文件，`mvn -B -ntp -T 3 -pl assembly -am verify` 使用隔离依赖仓库。18 个模块构建成功，Maven 两项测试通过。包 SHA-256 `402d54afdb76c6966eb51ec1a30c373164a2453cd7287b9107eaca5ec93c3889`。M0.2 快照重放通过，清单仅摘要变化。旧包见 M0.2 清单。

## 预期与结果

重放符合声明，拒绝未认证保证且原 checkpoint 不变。

Kafka 3.9.2 输入同键 A、B，在写入后缺失提交标记的副本上重放，输出各两份。exactly-once 在启动前抛 IllegalArgumentException，逐文件比对原 checkpoint 一致。Iceberg 1.10.2 同批 7 追加产生 2 → 4 行，合并 1 → 1 行。

TC-KAFKA-003/004。两种 JDK 的 Iceberg 合并本次均选中 A，契约允许 A 或 B。直接调用 IcebergForeachBatchFn，未验证 Kafka 到 Iceberg 全链路或其他目标。仅声明普通消息重放边界，未引入 CDC。

Spark 4.1 / JDK 17、21 尚无本项目适配构件，均 NOT_RUN。本次只记录本地工程交付，未登记双版本候选发行物或宣告需求验收。
