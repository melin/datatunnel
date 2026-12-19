# M0.2 发行包方向清单

`datatunnel-5.0.0-SNAPSHOT.tar.gz` · SHA-256 `67d98abb36da760d6cc34ce6f7d87047c309d099a165cde7f9ed19615b43b809`

README JDBC 组按原拼写展开。源码列为 SPI 所在模块，包内列已核对实现类。枚举按当前源码检查。实测只覆盖本地固定 SQL，未跑的方向不代表不支持。

| 标识 | 方向 | README | 源码 | 包内 JAR | 枚举 | 差异 | 实测 |
|---|---|---|---|---|---|---|---|
| aerospike | read | √ | — | — | — | 声明缺包 | NOT_RUN |
| aerospike | write | √ | — | — | — | 声明缺包 | NOT_RUN |
| bigquery | read | √ | — | — | — | 声明缺包 | NOT_RUN |
| bigquery | write | √ | — | — | — | 声明缺包 | NOT_RUN |
| cassandra | read | √ | cassandra | — | √ | 声明缺包、源码未打包 | NOT_RUN |
| cassandra | write | √ | cassandra | — | √ | 声明缺包、源码未打包 | NOT_RUN |
| clickhouse | read | √ | clickhouse | — | √ | 声明缺包、源码未打包 | NOT_RUN |
| clickhouse | write | √ | clickhouse | — | √ | 声明缺包、源码未打包 | NOT_RUN |
| cos | read | √ | s3 | datatunnel-connector-s3-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| cos | write | √ | s3 | datatunnel-connector-s3-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| dameng | read | — | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | 未声明 | NOT_RUN |
| dameng | write | — | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | 未声明 | NOT_RUN |
| db2 | read | √ | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| db2 | write | √ | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| delta | write | — | kafka | datatunnel-connector-kafka-5.0.0-SNAPSHOT.jar | √ | 未声明 | NOT_RUN |
| doris | read | √ | doris | — | √ | 声明缺包、源码未打包 | NOT_RUN |
| doris | write | √ | doris | — | √ | 声明缺包、源码未打包 | NOT_RUN |
| elasticsearch | read | — | elasticsearch | — | √ | 源码未打包 | NOT_RUN |
| elasticsearch | write | √ | elasticsearch | — | √ | 声明缺包、源码未打包 | NOT_RUN |
| feishu | write | — | http | — | — | 源码未打包 | NOT_RUN |
| ftp | read | √ | ftp | datatunnel-connector-ftp-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| ftp | write | √ | ftp | datatunnel-connector-ftp-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| gauss | read | — | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | — | 未声明、枚举缺失 | NOT_RUN |
| gauss | write | — | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | — | 未声明、枚举缺失 | NOT_RUN |
| greenplum | read | √ | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| greenplum | write | √ | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| guassdb | read | √ | — | — | — | 声明缺包 | NOT_RUN |
| guassdb | write | √ | — | — | — | 声明缺包 | NOT_RUN |
| hana | read | √ | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| hana | write | √ | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| hashdata | read | √ | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| hashdata | write | √ | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| hbase | read | √ | hbase | — | √ | 声明缺包、源码未打包 | NOT_RUN |
| hbase | write | √ | — | — | √ | 声明缺包 | NOT_RUN |
| hdfs | read | √ | hdfs | datatunnel-connector-hdfs-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| hdfs | write | — | hdfs | datatunnel-connector-hdfs-5.0.0-SNAPSHOT.jar | √ | 未声明 | NOT_RUN |
| hive | read | √ | hive | datatunnel-connector-hive-5.0.0-SNAPSHOT.jar | √ | — | PASSED |
| hive | write | √ | hive | datatunnel-connector-hive-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| iceberg | write | — | kafka | datatunnel-connector-kafka-5.0.0-SNAPSHOT.jar | √ | 未声明 | NOT_RUN |
| kafka | read | √ | kafka | datatunnel-connector-kafka-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| kafka | write | √ | kafka | datatunnel-connector-kafka-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| kingbasees | read | √ | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| kingbasees | write | √ | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| log | write | √ | log | datatunnel-connector-log-5.0.0-SNAPSHOT.jar | √ | — | PASSED |
| maxcompute | read | √ | maxcompute | — | √ | 声明缺包、源码未打包 | NOT_RUN |
| maxcompute | write | √ | maxcompute | — | √ | 声明缺包、源码未打包 | NOT_RUN |
| minio | read | √ | s3 | datatunnel-connector-s3-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| minio | write | √ | s3 | datatunnel-connector-s3-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| mongodb | read | √ | mongodb | datatunnel-connector-mongodb-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| mongodb | write | √ | mongodb | datatunnel-connector-mongodb-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| mysql | read | √ | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| mysql | write | √ | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| oceabase | read | √ | — | — | — | 声明缺包 | NOT_RUN |
| oceabase | write | √ | — | — | — | 声明缺包 | NOT_RUN |
| oceanbase | read | — | jdbc、oceanbase | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | 未声明、重复注册、实现不一致 | NOT_RUN |
| oceanbase | write | — | jdbc、oceanbase | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | 未声明、重复注册、实现不一致 | NOT_RUN |
| opensearch | read | — | opensearch | — | — | 源码未打包 | NOT_RUN |
| opensearch | write | — | opensearch | — | — | 源码未打包 | NOT_RUN |
| oracle | read | √ | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| oracle | write | √ | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| oss | read | √ | s3 | datatunnel-connector-s3-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| oss | write | √ | s3 | datatunnel-connector-s3-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| paimon | write | — | kafka | datatunnel-connector-kafka-5.0.0-SNAPSHOT.jar | √ | 未声明 | NOT_RUN |
| postgresql | read | √ | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| postgresql | write | √ | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| redis | write | √ | redis | — | √ | 声明缺包、源码未打包 | NOT_RUN |
| redshift | read | √ | redshift | datatunnel-connector-redshift-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| redshift | write | √ | redshift | datatunnel-connector-redshift-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| s3 | read | √ | s3 | datatunnel-connector-s3-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| s3 | write | √ | s3 | datatunnel-connector-s3-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| snowflake | read | √ | snowflake | — | √ | 声明缺包、源码未打包 | NOT_RUN |
| snowflake | write | √ | snowflake | — | √ | 声明缺包、源码未打包 | NOT_RUN |
| spark | read | √ | hive | datatunnel-connector-hive-5.0.0-SNAPSHOT.jar | √ | — | PASSED |
| spark | write | √ | hive | datatunnel-connector-hive-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| sqlserver | read | √ | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| sqlserver | write | √ | jdbc | datatunnel-connector-jdbc-5.0.0-SNAPSHOT.jar | √ | — | NOT_RUN |
| starrocks | read | √ | starrocks | — | √ | 声明缺包、源码未打包 | NOT_RUN |
| starrocks | write | √ | starrocks | — | √ | 声明缺包、源码未打包 | NOT_RUN |
| tidb | read | √ | — | — | — | 声明缺包 | NOT_RUN |
| tidb | write | √ | — | — | — | 声明缺包 | NOT_RUN |
