# TASK-TEST-007 三入口对账与差异检测

实现提交 1e8514bc1ad80f4518429e63ef0005ad1b9aae8d

TR-TEST-006 / TDS-TEST-004 / AC-TR-TEST-006-03 / TC-TEST-011。测试代码按上述实现提交复核。被测发行包均在独立分支创建前从合并后的 master 7a29065a27fef831862e64180481aece5351e18b 构建。本轮未修改产品运行时代码、用户命令、手册或发行包内容。

## 执行和预期

JDK 17 依次运行 ./mvnw -o -ntp -B -gs /tmp/dtc/settings.xml -Pspark-LINE -pl assembly -am clean package 以及 bash dev/distribution/check-package.sh LINE。两条线打包和校验通过。按照[本地回放](../../../../dev/risks/integration.md) 配置 SPARK_HOME、JAVA_HOME 和 H2 2.3.232，JVM 使用 UTC。按组合执行 replay_entries.py，汇总使用 review_local.py。预期三种入口从同一文件输入得到等价结果，所有负例必须被识别。输入为种子 20261222 的 10000 行合成数据，覆盖中文、重复键、完整重复行、NULL、空串、精度边界、二进制和微秒时间。

| Spark / Scala | JDK | SQL / CLI / SDK 目标实际行数 | Log | 负例 |
|---|---|---|---|---|
| 3.5.8 / 2.12.18 | 11 | 10000 / 10000 / 10000 | 1 | 9/9 |
| 3.5.8 / 2.12.18 | 17 | 10000 / 10000 / 10000 | 1 | 9/9 |
| 4.1.2 / 2.13.17 | 17 | 10000 / 10000 / 10000 | 1 | 9/9 |
| 4.1.2 / 2.13.17 | 21 | 10000 / 10000 / 10000 | 1 | 9/9 |

## 实测与评审

独立 JDBC 回读与生成器逐行核对，12 次传输均无差异。对回读副本交换 label、复制并同时删除另一行、单行遗漏，36 次均检出。四组 Log 只写。每次 H2 传输对应读写两个方向，合计 28 份记录。对账采用磁盘索引，核对完整编码及重数。差异保留桶、列名和数量。数据规模边界 0、1、255、256、257、10000 在主机单元测试覆盖，四组端到端仅运行一万行。tools/requirements/ci.sh quality 实测 47 项通过。

[本机汇总](local-review.json) 保留发行摘要与原始报告索引。[脱敏原始报告](local-reports.jsonl) 每行含 LF，对应汇总中的一个 SHA256。首次 3.5/JDK 11 探测后强化 Log 行集断言，第二次全矩阵独立执行。将首轮 SQL 读取报告连同原摘要替换第二轮记录，返回 BLOCKED 和 case identity mismatch。完整第二轮返回 REVIEW_REQUIRED，未登记正式 EV，未修改候选绑定。

范围限于本机临时 H2 文件和 Log。未接入外部账号、并发取消、提交故障或夜间候选调度。CI 预览场景和运行单测，新增端到端脚本在本机执行。未调整分支保护和发布条件。
