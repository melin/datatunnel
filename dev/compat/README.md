# M0.2 本地复核

使用与源码同版本的可信发行包、JDK 17、Python 3.11 和 Spark 3.5.8 运行时（绝对路径，不含其他 DataTunnel 类）。固定 UTC、local[2]，fixture 两行分别为 (1,A) 和 (2,NULL)。TSV 为从来源改写的最小样例，按表头和有序行比较 Log 输出。凭据引用只替换为一次性随机值并解析计划，不访问外部服务。

```sh
python3.11 -B -m unittest discover dev/compat
python3.11 dev/compat/snapshot.py "$ARCHIVE" --spark-classpath "$SPARK_HOME/jars/*" --output /tmp/matrix.md
```

省略 classpath 可仅对照静态声明。matrix.md 为冻结快照。每个方向独立统计，缺口对应表头的归档名与摘要。重复注册按模块列出，不预测加载优先级。枚举仅按原名匹配。PASSED 仅指对应 SQL 的本地行为，不验证外部 Hive 服务或其他写入模式。
