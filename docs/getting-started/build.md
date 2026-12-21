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

## 其他构建方式

`./mvnw clean package -DskipTests` 跳过测试，只用于快速打包。全量验证运行 `./mvnw clean verify`。使用 `./mvnw -pl sdk -am clean install` 把 SDK 安装到本地 Maven 仓库。通过 `-s` 指定企业镜像配置，确保可访问所需厂商仓库。预热 Wrapper 和所有目标后，在同一镜像 ID 下执行 `./mvnw -o clean package`。缺项时按报错坐标补全缓存。

[下一步安装](installation.md) · [版本对照](../reference/compatibility.md)
