# TASK-JDBC-001 · FR-JDBC-001

实现提交 `b8acf15c3ec839392f3527a367d0d6d19544f5f2`，设计 TDS-TEST-001。按 [隔离回归说明](../../../../dev/risks/README.md) 运行 `bash dev/risks/run.sh OracleBounds`。

## 环境与范围

macOS arm64，Spark 3.5.8 / Scala 2.12，JDK 11.0.23、17.0.13。改动包使用 JDK 17 在 43f5629 隔离副本叠加本轮 core、Kafka、JDBC 四个源码文件，`mvn -B -ntp -T 3 -pl assembly -am verify` 使用隔离依赖仓库。18 个模块构建成功，Maven 两项测试通过。包 SHA-256 `402d54afdb76c6966eb51ec1a30c373164a2453cd7287b9107eaca5ec93c3889`。M0.2 快照重放通过，清单仅摘要变化。旧包见 M0.2 清单。

## 预期与结果

按单连接实测上下界生成四个分区，逐键无遗漏或重复，空表与单行表边界正确。

Oracle Free 23 双 JDK 实测 40000 行为 4 分区，空表和单行表各 1 分区。三个样本复用配置对象，全部通过单连接键集逐行删除比对和剩余集合检查。

旧包 JDK 17 的上界为 251707，实际应为 4294894721，分区数仅 1，见 BUG-JDBC-001。复核聚合列别名、空值清理、单行相等边界。TC-JDBC-001/002 使用镜像 gvenzl/oracle-free:23-slim-faststart，摘要 sha256:cebd977833411a42170777d8e9ccf616a028a2bb137ae96498354ab6c7510268。以下哈希值来自当次数据库，随 ROWID 而变。

```text
JDK 17
size=40000 bounds=251707..4294894721 expected=251707..4294894721 partitions=4 rows=40000
size=0 bounds=null..null expected=null..null partitions=1 rows=0
size=1 bounds=4106491102..4106491102 expected=4106491102..4106491102 partitions=1 rows=1
JDK 11
size=40000 bounds=251707..4294894721 expected=251707..4294894721 partitions=4 rows=40000
size=0 bounds=null..null expected=null..null partitions=1 rows=0
size=1 bounds=4093249018..4093249018 expected=4093249018..4093249018 partitions=1 rows=1
```

Spark 4.1 / JDK 17、21 尚无本项目适配构件，均 NOT_RUN。本次只记录本地工程交付，未登记双版本候选发行物或宣告需求验收。
