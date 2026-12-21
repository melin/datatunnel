# TASK-PERF-004 交付评审

NFR-PERF-004 · TDS-PERF-002 · AC-NFR-PERF-004-01

实现提交 `bf70f0831ca738ab06bea22d47cc222ee4c0ec8c`

预期样本可恢复，跨环境比较受控，四组启动观测可追溯。

实际800 个样本复算一致，9 组告警，追加 60 次诊断，A22 完整可比基线仍阻塞。

## 实测范围

使用主干 a1de14b3e549622f543201651aae426bb1f58703，JDK 17 分别执行 `./mvnw -o -pl assembly -am -Pspark-3.5 clean package` 和 4.1 对应命令，两线均成功。固定 JVM 参数 `-XX:ActiveProcessorCount=2 -XX:TieredStopAtLevel=1`，依次配置 JAVA_HOME 与 SPARK_HOME，在本机回环地址运行。每组命令如下。

```bash
python3.11 -B dev/release/baseline.py "$ARCHIVE" "$RESULT" --resources "2 cpu, tier1" --samples 20
```

四个环境各 200 个样本，按 20 个值中第 19 小值复算 P95。下表为毫秒，取整仅用于展示。每行链接指向带原始毫秒值、构件摘要和运行环境的记录。

| Spark / JDK | 分组 | help | version | plugins list | doctor | SELECT 1 | 超限 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| [4.1-17](perf-004/4.1-17.json) | cold | 188 | 511 | 560 | 826 | 8040 | 无 |
| [4.1-17](perf-004/4.1-17.json) | warm | 181 | 510 | 515 | 462 | 7770 | 无 |
| [3.5-11](perf-004/3.5-11.json) | cold | 679 | 1191 | 761 | 1812 | 9009 | help、version |
| [3.5-11](perf-004/3.5-11.json) | warm | 458 | 1110 | 1262 | 1410 | 14505 | version |
| [3.5-17](perf-004/3.5-17.json) | cold | 549 | 1356 | 1604 | 1261 | 7725 | help、version |
| [3.5-17](perf-004/3.5-17.json) | warm | 347 | 857 | 1868 | 1178 | 8288 | 无 |
| [4.1-21](perf-004/4.1-21.json) | cold | 782 | 902 | 1594 | 2743 | 15179 | help、sql |
| [4.1-21](perf-004/4.1-21.json) | warm | 430 | 1121 | 2002 | 1313 | 12947 | version、plugins |

## 告警复核

按表中顺序串行运行，启动时主机一分钟平均负载分别为 6.31、19.28、109.60、43.11。虽未并发执行本项目构建，机器存在其他负载。按原门槛评估共 9 组告警，保留观测值，不据此判定版本回退。冷组每次更换工作目录和用户目录，暖组预热后复用目录。未清空系统页缓存。

[追加 JDK 11 诊断](perf-004/diagnostic-11.json) 复用同一 3.5 包和 Spark 运行文件，每轮按 help、version、plugins list 循环左移一次，每命令冷启动 20 次，共 60 次，记录开始前的主机一分钟平均负载、子进程 CPU 与实际耗时。负载在 38.34 到 51.43 之间。P95 分别为 450、1021、1174 毫秒，仅 version 超限。上轮 plugins list 告警在本次两次冷组观测中均未复现，version 仍需在空闲机定位。追加测量不覆盖主矩阵。

## 评审与验收边界

- 原工具在第三次计时超时后丢失前两条样本。现在每条成功计时原子替换输出，恢复时校验上下文并重新预热。环境与旧记录不匹配时不计算构建回退。对照历史的 P95 由原始耗时重算，拒绝不完整、非正数或非有限数据。
- `python3.11 -B -m unittest discover dev/release -p test_baseline.py` 七项与 test_distribution_proof.py 一项通过。实现提交前对 Java 版本查询统一环境并整理代码。对四份已完成启动记录的副本用原命令加 `--resume` 复查，结果逐字节相同，无新增样本。
- 范围仅研发工具和报告，未改发行入口、用户命令或兼容语义。对照包是主干构件。性能专项不改变 [PR #17 合并后主干的 CI 结论](https://github.com/melin/datatunnel/actions/runs/50771463469)。
- `tools/requirements/dt-req verify NFR-PERF-004 --format json` 缺少匹配的通过证据。A22 保持阻塞。需在稳定资源下复核启动告警，并在两条运行线上使用 JDK 17 分别对六类构建采满至少 20 次。仅对同环境的完整记录判定大于 20% 的构建回退。未变更发行范围、候选包或验收结论。
