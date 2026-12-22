# Q2.3 本机隔离组件回放

只在可信、一次性的本机 Docker 环境使用。需要 Python 3.11、Docker CLI、AWS CLI v2 和对应 JDK。调度程序拒绝远端 Docker 地址，不从上下文读取任意服务地址，不拉取镜像。不要挂载生产数据。所有容器仅向 127.0.0.1 发布随机端口。不要在测试过程中导出容器配置或原始日志，宿主机 Docker 管理员可读取进程环境。

## 准备

1. 按 dev/risks/README.md 准备两条线各自的 DT_CP。使用匹配的 Spark jars、同一提交的 assembly/target/runtime 副本，以及 dev/spark/storage.md 列出的 4.1 外置 S3A 依赖。JDBC 需要 Connector/J 8.4.0、PostgreSQL 42.7.7。不要混用两条线的 JAR。
2. 对每条线运行 `python3.11 -B dev/risks/components.py digest`。按 DT_CP 顺序展开星号目录，各目录按文件名排序。每个 JAR 取 SHA256 小写十六进制、两个空格、文件名和 LF，整体再取 SHA256。这里的 artifacts 标识被测运行类路径，不能用于正式候选包签署。
3. 准备本地 PostgreSQL 16、MySQL 8.0 和 MinIO server 镜像。用 `docker image inspect --format '{{.Id}}' IMAGE` 分别取完整镜像 ID。MinIO 镜像的 ENTRYPOINT 需为 minio，启动参数为 server /data。回放版本和构建说明见 TASK-TEST-008 报告。
4. 参见 [Q2 上下文](integration.md)，使用 event 为 isolation、paths 为空数组、实际被测产品提交 head、独立 runId、正整数 attempt、两条线的 artifacts 和 images 对象。images 的三个键是 postgresql、mysql、minio，值为上述带 sha256 前缀的本机镜像 ID。每次重试使用新目录和递增 attempt，单独保留前次失败。禁止拼接不同轮次的报告。

## 执行

在项目根目录使用下列命令，CP35 和 CP41 对应上述 DT_CP，输入文件与输出目录放在临时工作区。宿主只保存合成数据和脱敏证据，不需要提供云端凭据。

```bash
component_cell() {
  JAVA_HOME="$1" DT_CP="$2" SPARK_LOCAL_IP=127.0.0.1 \
    python3.11 -B dev/risks/components.py "$WORK/isolation.json" \
      "$WORK/iso-$3-$4" "$3" "$4" isolation
}
component_cell "$JDK11" "$CP35" 3.5 11
component_cell "$JDK17" "$CP35" 3.5 17
component_cell "$JDK17" "$CP41" 4.1 17
component_cell "$JDK21" "$CP41" 4.1 21
python3.11 -B dev/risks/review_local.py "$WORK/isolation.json" "$WORK"/iso-* >"$WORK/review.json"
```

每组启动两个不同的网络、工作目录和六个真实容器。通过独立客户端写入同名 orders 表及 dt-q23/input/seed.csv，各组键值不同。两组都先经 DataTunnel SQL 完成 MinIO CSV 往返及 PostgreSQL 到 MySQL 的写入。独立 AWS CLI 和 JDBC 回读行集。确认第一组反向写入在 PostgreSQL 触发器中进入 PgSleep 后才终止它，核对剩余容器 ID，恢复第二组反向写入并再次核对。超时未命中故障点时失败。

每组资源只按本轮唯一所有权标签查找并核对，清理容器及匿名卷后再删除网络。正常退出和 SIGTERM 运行清理逻辑，独立看护进程在管道关闭或超时时兜底回收容器、网络。看护进程不删除宿主目录。若宿主崩溃，需根据原始报告的 resources 和 Docker 标签人工核实残留。不允许全局清理。每份原始报告只保存场景身份、脱敏断言和统计，不复制数据库口令、访问密钥或原始日志。

此组仅验证回环环境中的协议、方向和中断隔离，不代表托管 AWS、真实 OSS 或其他数据库已经验收。

## PostgreSQL 提交故障回放

准备 event 为 fault 的上下文，使用独立 runId，images 只需 postgresql。其余字段与本机隔离验证相同。按四个组合运行以下命令，所有报告来自同一次 attempt。

```bash
fault_cell() {
  JAVA_HOME="$1" DT_CP="$2" SPARK_LOCAL_IP=127.0.0.1 \
    python3.11 -B dev/risks/components.py "$WORK/fault.json" \
      "$WORK/fault-$3-$4" "$3" "$4" fault
}
fault_cell "$JDK11" "$CP35" 3.5 11
fault_cell "$JDK17" "$CP35" 3.5 17
fault_cell "$JDK17" "$CP41" 4.1 17
fault_cell "$JDK21" "$CP41" 4.1 21
python3.11 -B dev/risks/review_local.py "$WORK/fault.json" "$WORK"/fault-* >"$WORK/result.json"
```

每组使用独立 PostgreSQL，分别建立原表、主键、检查约束及依赖视图。在 SparkRun.transfer 内调用实际 PostgreSqlHelper.replace。两个 Spark 分区各两行，经同一事务的 COPY 暂存及发布。用独立 JDBC 连接按序核对全部键和表、视图标识及定义。非事务序列记录约束实际求值次数。

| 故障点 | 注入与命中依据 | 目标状态 |
|---|---|---|
| partition-check | 第二分区首行违反约束，SQLState 23514，检查次数为 3，未进入提交 | 旧键 1 至 10000 |
| before-commit | 在调用真实 JDBC commit 前关闭连接并抛出异常，真实提交数为 0 | 旧键 1 至 10000 |
| lost-ack | 真实 commit 完成后测试代理丢弃回执并抛出异常，真实提交数为 1 | 新键 10001 至 10004 |

后两种故障都在 JDBC 调用边界注入，未模拟物理网络分区。提交状态未知时报告保留 UNKNOWN、目标标识和空提交量，调用 nextAttempt 必须被拒绝。每个独立故障只允许一个执行尝试。三个样本均为安全覆盖，不扩展到其他提交模式或其他数据库。
