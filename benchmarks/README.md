# M0.4 单机基准

需要 Bash、Docker、Python 3.11、JDK 和可信发行包。使用绝对路径的 Spark 运行时和同一条线的解压目录，确保类路径没有其他版本的 DataTunnel。脚本要求输出目录尚不存在。每次运行在临时目录中生成数据，数据库只映射到回环地址，结束即回收。本地测试容器采用 trust 认证，限隔离测试机使用。

```bash
export JAVA_HOME=/path/to/jdk
export DT_CP="$SPARK_HOME/jars/*:$DT_LIB/*"
bash benchmarks/run.sh /tmp/m04-run
python3.11 benchmarks/report.py /tmp/m04-run > /tmp/m04.json
python3.11 -B -m unittest discover benchmarks
```

- 资源固定为 PostgreSQL 16 容器 2 CPU、2 GiB，Spark local[2]、2 GiB 堆、4 个读取分区和 4 个 shuffle 分区。UTC，源表创建后不再修改。连接数按 PostgreSQL 授权、断开日志中的进程号统计，包括同库控制连接。保留数据库与 Spark 原始日志。
- 两张表各一百万行。id 取 1 至 1000000。窄表 p=id，宽表非 10 倍数的 p=1。payload 为 id 加种子 20261219 后的十进制文本的 MD5 十六进制，分别重复 1 或 8 次。SHA-256 输入按 id 顺序拼接 `id,p,payload` 和换行。Spark 核对每行内容、总数、不同 id 数、边界与有效字节。
- 每表第一次走未预热的 Spark 查询路径，随后三次复用会话。未手动清除主机或数据库缓存，不把首次耗时当作物理冷盘指标。规划从 read 入口计至返回 Dataset。总耗时包含规划、加载与核对。P95 为该轮 Task 时长最近秩，字节速只统计 payload。
- 文件复制通过 Hadoop 本地文件系统执行 DistCp，按相对路径逐个比较 SHA-256。复制后在第二次核对前删除一份目标文件，只把完整副本的耗时写入基线。覆盖测试在临时库走 truncate，按主键唯一性、范围、数量与排序摘要复核。此处未评估故障安全。
- 在相同硬件、网络和配置下使用 `--previous /path/to/prior.json`。任一表三次热运行行速逐次均低于对应历史值的 90% 时，必须提供 `--reason` 记录调查结论，仍以状态 2 退出。无历史结果只报告首次基准。结果不外推到远程文件系统或集群。
