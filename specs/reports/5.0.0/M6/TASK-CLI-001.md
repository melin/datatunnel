# TASK-CLI-001 · FR-CLI-001

实现提交 `5bcba5130274c4a9bc1f025371be090977156fa1`，设计 TDS-CLI-001。

## 预期

从独立 CLI 执行 run、validate、explain，核对执行行集一致，只读无副作用，JSON 与日志分流。参数错误和运行失败分别发生，核对返回可区分的非零状态。

## 实测

四组各执行 8 个独立进程，SQL 和 JSON 均得到 2=10.20、4=3.45、9=0.00。只读检查目标保持为空，错误定义返回 2，删除测试源表后退出 3 且目标未变。

使用 ./mvnw -Pspark-版本 -pl assembly -am clean verify 和 dev/spark/pack.py 冻结两套开发库，分别安装工作树 bin/datatunnel 并运行 python3.11 dev/cli/check.py BUNDLE。环境见 README，初次 Checkstyle 失败已修复，双线构建和两项矩阵工具测试通过。仅验证本机 H2，未验证集群或 RC1。
