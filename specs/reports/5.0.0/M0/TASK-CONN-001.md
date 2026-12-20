# TASK-CONN-001 · TR-CONN-001

实现提交 `83037e8efeafff1df7586351fb1604ee79181d75`。设计 `TDS-COMPAT-001`。

## 验证

预期为按方向区分声明、注册和执行，仅有读包时提示缺写。实际结果为源码 69、包内 50，Hive 读、Spark 读、Log 写实测通过，reader-only.tar.gz 样例写方向显示声明缺包且 NOT_RUN。

按 `dev/compat/README.md` 运行 snapshot.py 和 3 项 unittest，退出码 0。使用 host-build.json 首包与同版 Spark Maven 运行时。对照 `dev/compat/cases.tsv` 和 `dev/compat/matrix.md` 复核，OceanBase 源码有两个提供者，包内只有 JDBC。外部连接未运行。
