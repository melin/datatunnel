# TASK-BUILD-004 · TR-BUILD-003

实现提交 `f1fc4139febeeb614317b6ab63e5424b25c63dcc`，设计 TDS-BUILD-002。

## 预期

构建顺序不影响版本标识。

## 实测

双向顺序分别生成对应 Scala 和 Spark 标签，错标被拒绝。

JDK 17 开发验证，运行 `./mvnw -Pspark-X -pl api -am clean package`。最终程序集四组合复验见 TASK-SPARK-005。
