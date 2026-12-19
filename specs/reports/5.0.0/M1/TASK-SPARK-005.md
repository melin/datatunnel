# TASK-SPARK-005 · NFR-SPARK-001

实现提交 `8d499b0c51312a541ce85f575d27dcad9b18d009`，设计 TDS-SPARK-002。

## 预期

两条线分别构建一次，四个运行组合结果一致，缺项失败。

## 实测

双线四个运行组合均通过核心冒烟与缺项检查。SQL 回放、HELP 五列、三个导出值、错误限定名、重试读取 3 和并发读取 11、DistCp 键 1/2/3 全部符合预期。

按 [矩阵说明](../../../../dev/spark/README.md) 执行 verify.sh 和 matrix.py，见 matrix 目录和 manifest-3.5.json、manifest-4.1.json。macOS 本地 driver 和 executor 同包，未验证跨主机分发。初次 HELP 数组越界已修复。单测逐项移除环境和替换清单均拒绝。
