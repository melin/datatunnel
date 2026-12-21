# DataTunnel

在解压目录用 `shasum -a 256 -c SHA256SUMS` 核对内容。设置 JAVA_HOME 和匹配 release.json 的 SPARK_HOME，再运行 `bin/datatunnel doctor`。外置 JDBC 驱动放在 drivers。不要混用不同 Spark 线的 JAR。
