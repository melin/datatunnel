# TASK-BUILD-001 · TR-BUILD-001

实现提交 `4bd4330b8aeed3fe6a608744591740130a52f11c`。设计 `TDS-BUILD-001`。

## 验证

预期为根与子模块版本、来源一致并记录插件；第二个空仓库重新构建。实际结果为25 个活动模块的有效模型均为 5.0.0-SNAPSHOT，根及连接器父坐标匹配，插件清单一致；两次独立 checkout 和空 Maven 本地仓库 verify 成功，均无工作区差异，未解析外部 DataTunnel 父包。

原始 7db6d86 在空仓库解析 4.2.0 父工程失败。统一根及 28 个子 POM，包括暂未聚合的模块。Spark 3.5 恢复使用 Scala 2.12 匹配的解析器、日志 Dataset、JDBC 和 Kingbase 方言。原 Spark 4 方言暂存于 `connectors/jdbc/src/main/spark-4`，未激活。保留 JDBC 查询及现有业务逻辑。Hadoop 3.3 S3A 使用 AWS SDK v1，Redshift 保留 STS v2。固定 MongoDB 与 Tea 依赖范围，对齐 Jackson 2.15，避免 Spark 启动失败。

在 JDK 17 下执行 `python3.11 dev/verify-build.py --jobs 3 --settings <测试镜像配置>`。首次测试镜像缺少依赖范围元数据，已修正第三方元数据并重建。使用本机第三方 Maven 文件镜像，排除 com/superior/datatunnel，补充从 Central 获取的 Iceberg 1.10.2。两个仓库均从空目录开始。未验证全量依赖仅从公网下载，不承诺两次归档字节相同。

首批范围包含父坐标、接口及阻塞构建的插件调整，需在同一反应堆内切换。双版本适配、发行插件、数据库实测及 M0.2 尚未执行。

完整环境、插件版本、发行包与原始日志摘要见 [构建清单](host-build.json)。两轮原始日志位于执行机临时工作目录 `/private/tmp/dt-m01.qTdJVH/dt-build-c5_n65nl/{first,second}`，清理后可通过脚本重新生成。host 证据关联构建清单，不作为生产兼容认证。

两次归档 SHA-256 不同。解开 DataTunnel JAR 后对照两组各 681 个文件条目，唯一内容差异位于 `git.datatunnel.properties` 的 `git.build.time`。此处验证可从清洁检出构建，不承诺逐字节复现。
