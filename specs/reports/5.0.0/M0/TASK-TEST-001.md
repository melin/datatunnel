# TASK-TEST-001 · TR-TEST-001

实现提交 `83037e8efeafff1df7586351fb1604ee79181d75`。设计 `TDS-COMPAT-001`。

## 验证

预期为历史语法与输出一致，仅保留可替换的引用。实际结果为cte-star、alias、escape、nested 的表头与行集均匹配 cases.tsv，随机值替换后解析为 DataTunnelExprCommand，明文负例被拒绝。

按 `dev/compat/README.md` 运行 snapshot.py 和 3 项 unittest，退出码 0。使用 host-build.json 首包与同版 Spark Maven 运行时。对照 `dev/compat/cases.tsv` 和 `dev/compat/matrix.md` 复核，OceanBase 源码有两个提供者，包内只有 JDBC。外部连接未运行。
