# TASK-SPARK-007 交付评审

FR-SPARK-001 · TDS-SPARK-004 · AC-FR-SPARK-001-01, AC-FR-SPARK-001-02, AC-FR-SPARK-001-03

实现提交 `ced02defad7988390ac6c1a4ac4555e368acd894`

预期集群在执行前核对资源，状态不明时不误报成功。

实际四组 Standalone 通过，YARN 控制契约通过，真实队列阻塞，Kubernetes 仅参考。

## 命令与结果

JDK 17 分别执行 `./mvnw -o -pl assembly -am -Pspark-3.5 package` 和 4.1 对应命令。源码副本缺 Git 元数据导致 4.1 首次失败，换本地克隆后均构建成功。以下是提交前工作树产物，内嵌版本 8b83cc5b，不作发布证据。

`bash dev/distribution/standalone.sh HOME HIVE_ZIP 5.0.0-SNAPSHOT` 在本机临时 Master 和独立 Worker 上验证。四组均返回 1、10.20 和 SUCCEEDED，Driver 有文件而 Executor 缺失时均捕获 NoSuchFileException。

| Spark | JDK | applicationId | 发行包 SHA256 |
| --- | --- | --- | --- |
| 3.5 | 11 | app-20261221161401-0000 | cac37ea4a70520c9052470686d86c4d3c01c1e6d0ccfcf994ad244a319604054 |
| 3.5 | 17 | app-20261221161444-0000 | cac37ea4a70520c9052470686d86c4d3c01c1e6d0ccfcf994ad244a319604054 |
| 4.1 | 17 | app-20261221161709-0000 | a972fdde67050d555c96bd0b2bd2066ef342fbcec6b6836f4752c2392060d00c |
| 4.1 | 21 | app-20261221161733-0000 | a972fdde67050d555c96bd0b2bd2066ef342fbcec6b6836f4752c2392060d00c |

## 评审与限制

`bash dev/distribution/yarn-control.sh HOME/bin/datatunnel` 使用 3.5 包和 JDK 17，临时替身验证状态丢失、运行、未确认取消、确认取消与重复取消。A20 四组真实 YARN 均 BLOCKED，缺本机隔离 Hadoop 服务与授权专用队列。恢复时须实测提交、查询、取消、掉线对账。Kubernetes 仅评审参考配置。资源探针只覆盖一个 Executor，不能代表全部节点。客户端状态未知时禁止重试。文档生成、检查和 10 项测试通过。
