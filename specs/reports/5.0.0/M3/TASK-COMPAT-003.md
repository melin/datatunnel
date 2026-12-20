# TASK-COMPAT-003 · NFR-COMPAT-002

实现提交 `f2dcba3991a5533c6869366a4bbfc7e770f13b8a`，设计 TDS-SQL-003。

## 预期

未批准差异阻断回归。

## 实测

四组合均经 parsePlan 原样委托，七个场景零差异，非法语句位置 2:22。逐字节相同的对照输出见 [native.tsv](native.tsv)。单测分别修改入口、错误行、错误列、行集并清空语料，均被拒绝。

本地 macOS arm64，Spark 3.5.8 × JDK 11/17、4.1.2 × JDK 17/21。可通过 bash dev/spark/verify.sh LINE BUNDLE 重放。未在 GitHub 或生产环境运行 M3。 复用双版本构件，执行 python3.11 -B -m unittest discover dev/compat 与 compare.py native.tsv extended.tsv。无例外清单。
