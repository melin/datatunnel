# 12 · 工程重构与模块依赖

[规划首页](README.md) · [决策索引](16-decision-records.md) · 已确认规划，非当前发行说明

## 迁移原则

在原仓库 master 上建设新内核，先保留旧入口和适配器，再逐个替换实现。每次切换以任务或插件为单位，同一生产目标在同一窗口只允许一个实现发布。对照运行使用独立目标，禁止为验证而双写同一生产表。

## 模块与依赖

下图箭头表示“依赖”。图中模块为目标边界，允许早期用同一 Maven 模块内的包实现，拆分以确实需要独立使用或隔离依赖为准。

```mermaid
flowchart TD
    CLI[cli] --> Runtime[runtime]
    CLI --> Parser[parser]
    Runtime --> Planner[planner]
    Runtime --> Core[core]
    Planner --> Core
    Core --> API[api]
    API --> Model[model]
    Parser --> Model
    Core --> Common[common]
    Runtime --> SDK[connector-sdk]
    Plugin[connector implementations] --> SDK
    SDK --> API
    Runtime --> Bridge[spark-adapter-api]
    V35[spark-adapter-3.5] --> Bridge
    V41[spark-adapter-4.1] --> Bridge
    Bridge --> API
```

| 现有位置 | 目标归属 | 迁移切口 |
|---|---|---|
| [api](../../api/) | datatunnel-model、api、connector-sdk | 先分离纯 Java 模型，再将 Dataset 接口移入执行 SDK，保留旧签名适配 |
| [common](../../common/) | common、core | 保留通用工具，剥离插件发现、映射与业务规则 |
| [core](../../core/) | parser、core、planner、runtime、spark | 先隔离版本敏感实现，再让旧命令转交统一模型 |
| [connectors](../../connectors/) | datatunnel-connectors | 抽取 JDBC 方言和文件协议，拆出湖表模块，消除 Kafka 对目标实现的编译依赖 |
| [distcp](../../distcp/) | datatunnel-distcp | 保留语法，独立验证过滤、复制、限速与失败行为 |
| [assembly](../../assembly/) | datatunnel-assembly、cli | 用明确依赖清单生成 Runtime 和插件包，安装实测替代仅检查 pom |
| [examples](../../examples/) | examples、datatunnel-tests | 可重放演示进入回归集，认证与性能工程分别维护 |

datatunnel-bom 管理版本，不向模型注入运行依赖。StateStore、质量、事件、血缘先按 Runtime 内部包组织，纯协议留在 API。Plugin 依赖执行 SDK，Core 通过描述和接口发现插件，禁止反向依赖具体插件。Spark 专属实现只出现在需要该版本的构建中。

## 兼容入口与迁移顺序

1. 冻结 `com.superior.datatunnel` GroupId、Extension 类名、现有数据源别名和历史 SQL 语料。需要位于 org.apache.spark 下的实现集中到对应适配器。
2. 在旧入口增加适配层，统一生成任务描述。先比较计划和参数，再对隔离目标比较读写结果。禁止未知参数被静默丢弃。
3. 第一批用 Log、Spark/Hive、MySQL、PostgreSQL、S3/HDFS 验证模型和执行。第二批用 Paimon、Iceberg、Doris、StarRocks、ClickHouse、Oracle、SQL Server、SFTP 验证专有能力。第三批迁移其余方言、云数仓、Kafka 与 NoSQL。
4. 移除兼容代码前核对弃用周期、替代示例和实际使用记录。无法在对应 Scala 版本加载的旧二进制插件必须重编译。

## 工程约束

使用 Maven Wrapper、BOM、Enforcer 与 Toolchains。锁定插件版本，明确 Java release 与 Scala 目标。验证构建运行检查而不自动重写源码。每种 Profile 从空缓存构建，输出依赖树和重复类报告。发版构件可追溯到同一源码提交、锁定的环境和依赖清单。Maven 坐标对 Spark 目标和 Scala 后缀作区分，避免本地安装覆盖另一版本。

验收时单独创建一个仅依赖 model 的 Java 11 示例，验证可读写 JobSpec。再从外部工程编译最小 Source 插件，确保无需依赖 Core 实现类或改动枚举。

下一篇 · [测试、认证与发行](13-testing-and-release.md)
