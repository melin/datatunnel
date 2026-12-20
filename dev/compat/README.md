# M0.2 本地复核

使用与源码同版本的可信发行包、JDK 17、Python 3.11 和 Spark 3.5.8 运行时（绝对路径，不含其他 DataTunnel 类）。固定 UTC、local[2]，fixture 两行分别为 (1,A) 和 (2,NULL)。TSV 为从来源改写的最小样例，按表头和有序行比较 Log 输出。凭据引用只替换为一次性随机值并解析计划，不访问外部服务。

```sh
python3.11 -B -m unittest discover dev/compat
python3.11 dev/compat/snapshot.py "$ARCHIVE" --spark-classpath "$SPARK_HOME/jars/*" --output /tmp/matrix.md
```

省略 classpath 可仅对照静态声明。matrix.md 为冻结快照。每个方向独立统计，缺口对应表头的归档名与摘要。重复注册按模块列出，不预测加载优先级。枚举仅按原名匹配。PASSED 仅指对应 SQL 的本地行为，不验证外部 Hive 服务或其他写入模式。

## M3 原生 SQL 对照

在仓库根运行 `bash dev/spark/verify.sh LINE BUNDLE RESULTS`。NativeChecks 使用同一版本的 Spark，依次在两个独立仓库启动无扩展和有扩展的 Session。按场景记录原生入口、返回 schema、行集、表内容与异常位置。额外的代理探针要求原始 SQL 原样送到 delegate.parsePlan。错误列从零开始。

`verify.sh` 在临时目录内调用 `python3.11 dev/compat/compare.py native.tsv extended.tsv` 对照两个快照。存在差异时输出统一差异并以非零状态退出。未批准任何迁移例外。可用 `python3.11 -B -m unittest discover dev/compat` 复核行集、错误行列、入口被修改或语料缺失时的阻断。历史 DATATUNNEL 语义由 Replay 和 cases.tsv 单独核对。
