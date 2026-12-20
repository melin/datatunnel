# 05 · Spark 双版本兼容设计

[规划首页](README.md) · [决策索引](16-decision-records.md) · 已确认规划，非当前发行说明

## 目标矩阵

| 维度 | 存量线 | 主力线 |
|---|---|---|
| Spark | 3.5.x | 4.1.x |
| Scala 二进制版本 | 2.12 | 2.13 |
| 构建 JDK | 17 | 17 |
| 目标 Java 字节码 | 11 | 17 |
| 验证运行 JDK | 11、17 | 17、21 |
| 目标 Profile | spark-3.5 | spark-4.1 |

同一 Git 主干分别构建。公共模型以 Java 11 为最低兼容基线。矩阵描述 DataTunnel 选择支持的组合，具体补丁版本由 BOM 固定并随发行记录。历史 4.2 不加入正式矩阵。Java 编译使用 release 约束，Scala 编译目标、第三方字节码和实际 JDK 启动分别验收。

## 隔离边界

| 风险点 | 当前依据 | 目标处理和测试 |
|---|---|---|
| Catalyst ParserInterface | [parseRoutineParam](../../core/src/main/scala/com/superior/datatunnel/core/DataTunnelSqlParser.scala#L123) | 本地 3.5.8 与 4.1.2 接口核对中仅后者声明此方法。两套桥接实现各自编译，普通 SQL、CTE 和解析错误保留定位 |
| JDBC 方言 | [KingbaseDialect](../../connectors/jdbc/src/main/scala/org/apache/spark/sql/jdbc/KingbaseDialect.scala#L297) | 本地核对发现 classifyException 分别为二参和五参。适配器转换成统一错误分类，验证重试与不可重试异常 |
| 命令和指标 | [LeafRunnableCommand 与状态读取](../../core/src/main/scala/org/apache/spark/sql/datatunnel/sql/DataTunnelExprCommand.scala#L24) | 隔离命令注册、Catalog 访问、监听器和内部指标。并发任务验证上下文不串用 |
| 湖表依赖 | [Kafka POM](../../connectors/kafka/pom.xml#L21) 写死 Iceberg 4.1、Scala 2.13 构件 | 按目标组合解析 Runtime，移出 Kafka 公共依赖，禁止类路径混装 |
| SQL 语义 | 类型转换、溢出、时间与大小写配置 | 记录实际 Session 配置，在两个默认环境和显式相同配置下分别回归，差异不能仅靠全局关闭 ANSI 掩盖 |

适配器仅包装存在版本差异的入口。稳定 DataFrame API 可直接用于执行端。对外保留 `com.superior.datatunnel.core.DataTunnelExtensions`，每个运行包仅装入一个对应版本的实现。

## 构建验证方案

M1 已提供 Maven Wrapper。下面的命令使用 JDK 17，在两个独立检出目录分别构建发布程序集及其依赖。4.1 的连接器范围限 Hive、Log 和 JDBC。详见[四组合回放](../../dev/spark/README.md)。

```bash
./mvnw -pl assembly -am clean verify -Pspark-3.5
./mvnw -pl assembly -am clean verify -Pspark-4.1
```

1. 使用隔离工作目录及空的 Maven 本地仓库，验证父工程和依赖均可解析。两个 Profile 同开或选择未知组合时应失败。
2. 输出依赖树，扫描重复类、错误 Scala 后缀、第三方绑定与字节码。纯 Java 模型单独验证无 Spark、Scala、Hadoop 传递依赖。
3. 在矩阵的四个运行组合中，加载正式 Extension，执行普通 SELECT、CTE、HELP、一次真实同步、EXPORT 和临时目录之间的非破坏性 DISTCP。
4. 对比 NULL、Decimal 溢出、时区、字符串转换、列名大小写、保留字、Upsert 和异常分类。额外检查 Driver 与 Executor 实际加载的构件身份。
5. 保存 Spark 补丁版本、Scala、JDK、Hadoop 发行环境、连接器及 Runtime 清单。一次本地编译成功不代表整个版本系列已经认证。

下一篇 · [连接器架构与开发协议](06-connector-architecture.md)
