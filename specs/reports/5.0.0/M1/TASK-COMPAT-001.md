# TASK-COMPAT-001 · NFR-COMPAT-001

实现提交 `f1fc4139febeeb614317b6ab63e5424b25c63dcc`，设计 TDS-BUILD-002。

## 预期

识别混合 Scala 和过高字节码。

## 实测

两线开发包扫描通过，错标签、错 Scala、major 61 负例被拦截。

JDK 17 开发验证，运行 `CheckClasspath + bash dev/spark/check-negative.sh`。最终程序集四组合复验见 TASK-SPARK-005。
