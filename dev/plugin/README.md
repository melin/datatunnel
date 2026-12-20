# M4 外部只读插件示例

本例使用已冻结的 [Spark 测试包](../spark/README.md)。选择对应的 JAVA_HOME。以下命令由仓库根运行，工作目录必须是新建的。只对可信插件运行测试，插件和驱动将在 JVM 中执行。

```bash
line=3.5
bundle="$PWD/bundle-$line"
cp=$(python3.11 dev/spark/pack.py "$bundle")
work=$(mktemp -d)
export SPARK_LOCAL_IP=127.0.0.1
bash dev/plugin/build.sh "$line" "$bundle"/lib/datatunnel-api-*.jar "$bundle/spark" "$work/out"
bash dev/plugin/certify.sh "$work/out/sample.jar" "$cp" "$work/home"
```

build.sh 只用 API 与 Spark 依赖编译 [Sample](src/demo/Sample.java)，并写入当前 Spark 和 Scala 目标。安装目录为 `home/connectors/sample`。运行时使用已有的 DataTunnel 二进制包，插件编译和认证均无需重建 Core。完整测试入口为 `bash dev/spark/verify.sh LINE BUNDLE RESULTS`，另会运行 PluginChecks 与 OptionChecks。

1. 声明 ConnectorProvider 和 DataTunnelSource，将实现全名写入 META-INF/services/com.superior.datatunnel.api.ConnectorProvider。名称和别名不区分大小写，不能占用另一插件的名称。每个解析器共享提供者实例，运行状态放在 DataTunnelContext。
2. 声明 Source 参数，使用同一 OptionSchema 的 fields、jsonSchema() 和 markdown() 输出帮助、Schema 对象和中文表。敏感字段只传逻辑引用。旧插件继续使用 Bee 描述与 Bean 注解。
3. 只读 TCK 在独立 JVM 核对 JAR 来源和读取方向，验证 41、42 两行样本，拒绝 WRITE。脚本同时构造缺描述文件和实现类不可用的包，确保诊断可见。其他插件需按实际输入与样本定义自己的断言。

```sql
DATATUNNEL HELP SOURCE('demo-read');
DATATUNNEL SOURCE('sample') OPTIONS(columns=['*'],mode='from',start=42)
SINK('log') OPTIONS(numRows=10);
```

UPSERT 需实现 UpsertSink 并报告目标版本和真实唯一键。用 ConnectorRegistry.planUpsert 预检，再调用计划的 execute。执行前再次核对版本和键。并发 DDL 的最终一致性仍由目标实现保证。旧 SPI 不自动获得提交保证。
