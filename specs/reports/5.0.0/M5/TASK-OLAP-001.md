# TASK-OLAP-001 · FR-OLAP-001

缺少 Doris 与 StarRocks 隔离集群和匹配运行时。待两库各自验证导入、回读及单端失败隔离后恢复。

变更 `2fbdb9409bfb8f54ade4928c5239c1d481e5e900`。Spark 3.5.8 JDK 11 和 17 编译通过。用 `bash dev/spark/olap.sh "$BUNDLE"` 测试缺配置，两个数据库的读写各输出 BLOCKED，进程非零退出。没有实际导入、读取或注入服务故障，4.1 没有已认证的适配器和运行时。

重放需为 M5_OLAP_ADAPTERS 配置两份 DataTunnel 适配器的类路径。为本地两套隔离库预建 m5，分别用 DORIS_ 和 STARROCKS_ 前缀设置 USER、PASSWORD、HTTP_PORT、QUERY_PORT、RUNTIME，最后一项为各自 Spark 插件类路径。四个子进程分别用 JDBC 建两列临时表，以专用插件读取或写入两行并用另一方向核对。需另外确认一端导入异常时其余方向仍独立记录。
