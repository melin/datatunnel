# 从源码构建

[DataTunnel](../../README.md) › [手册](../README.md) › 从源码构建

在 Linux 或 macOS 准备 Bash、JDK 17、可写的缓存和临时目录。设置 JAVA_HOME，确保 PATH 中的 java 与之匹配。使用源码目录中的 Maven Wrapper，首次构建会下载 Maven 和依赖。系统 Maven 支持 3.9.x。

## 选择一条运行线

以下两条命令任选一条，省略 Profile 时默认使用 Spark 3.5。切换前先保存原包，clean 会删除之前的输出。

```bash
./mvnw clean package -Pspark-3.5
./mvnw clean package -Pspark-4.1
```

## 核对构建结果

在仓库根执行以下命令。Linux 也可以用 `sha256sum -c`。对外传输时应从可信渠道另外核对摘要。

```bash
cd assembly/target
shasum -a 256 -c datatunnel-*.tar.gz.sha256
tar -xzf datatunnel-*.tar.gz
cd datatunnel-*-spark-*/
shasum -a 256 -c SHA256SUMS
```

release.json 记录 Spark 和 Scala 版本。外置 Spark、JDK 与数据库驱动单独准备。target/runtime 仅用于内部回归，部署时只复制标准包。

## 单独构建插件

在仓库根使用 JDK 17。以下示例为 Spark 3.5 构建 Kafka 模块及其前置依赖。Spark 4.1 可以用 Hive 模块验证，同一个 ZIP 包含 hive 和 spark 两个服务名。当前 4.1 构建列表不包含 Kafka。

```bash
./mvnw -Pspark-3.5 -pl connectors/kafka -am clean package
./mvnw -Pspark-4.1 -pl connectors/hive -am clean package
```

在各模块的 target 目录查找带运行线和 Scala 二进制版本的 ZIP。默认插件版本与项目相同，可在单独构建时加 `-Dconnector.version=1.0.0`。这个参数只改变插件版本，兼容的核心版本仍取自本次构建。

从可信来源取得归档后，可在空目录检查内容。下面假定 KAFKA_ZIP 指向刚构建的 ZIP 的绝对路径。

```bash
(
  set -e
  cd "$(mktemp -d)"
  unzip -q "$KAFKA_ZIP"
  shasum -a 256 -c SHA256SUMS
  cat connector.json
)
```

connector.json 列出物理模块、版本、运行线和各读写服务的实现类。connector.jar 是模块本身，Kafka 的 lib 目录另含客户端。包内摘要用于检查文件完整性，不能证明来源可信。当前仅提供构建和核对，请勿直接覆盖安装目录。运行仍遵循[内置连接器说明](../deployment/connector-installation.md)。

## 其他构建方式

`./mvnw clean package -DskipTests` 跳过测试，只用于快速打包。全量验证运行 `./mvnw clean verify`。使用 `./mvnw -pl sdk -am clean install` 把 SDK 安装到本地 Maven 仓库。通过 `-s` 指定企业镜像配置，确保可访问所需厂商仓库。预热 Wrapper 和所有目标后，在同一镜像 ID 下执行 `./mvnw -o clean package`。缺项时按报错坐标补全缓存。

[下一步安装](installation.md) · [版本对照](../reference/compatibility.md)
