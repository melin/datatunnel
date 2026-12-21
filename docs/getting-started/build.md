# 从源码构建

[DataTunnel](../../README.md) › [手册](../README.md) › 从源码构建

准备 Git、JDK 17、Python 3.11、Bash、shasum、可写临时目录和足够的 Maven 缓存空间。设置 JAVA_HOME，确保 PATH 中的 java 与之匹配。建议从干净检出开始。

```bash
git clone https://github.com/melin/datatunnel.git
cd datatunnel
git rev-parse HEAD
"$JAVA_HOME/bin/java" -version
python3.11 --version
./mvnw -version
export OUT="$(mktemp -d)" CACHE="$(mktemp -d)"
bash dev/release/build.sh 3.5 "$OUT/3.5" "$CACHE/3.5"
bash dev/release/build.sh 4.1 "$OUT/4.1" "$CACHE/4.1"
python3.11 -B dev/release/check.py "$OUT/3.5" "$OUT/4.1"
python3.11 -B dev/release/check.py "$OUT/4.1" "$OUT/3.5"
```

脚本从当前提交创建临时克隆，未提交修改不会进入构件。每个输出目录必须尚不存在。每条线生成 build.log、开发验证用 bundle 和 dist。dist 下有 Runtime tar.gz、Connector ZIP、maven 目录内的 SDK JAR 与 POM、LICENSE、release.json 和 SHA256SUMS。外部依赖另备。校验脚本会在临时副本中测试错配拒绝。

## 在工作树验证改动

每个检出只用一条线。用 4.1 时在另一份干净检出将 line 改成 4.1。以下命令分别验证程序集、单个插件及 SDK，按需选择。

```bash
line=3.5
./mvnw -B "-Dmaven.repo.local=$CACHE/$line" "-Pspark-$line" -pl assembly -am clean verify
./mvnw -B "-Dmaven.repo.local=$CACHE/$line" "-Pspark-$line" -pl connectors/jdbc -am clean verify
./mvnw -B "-Dmaven.repo.local=$CACHE/$line" "-Pspark-$line" -pl sdk -am clean verify
```

程序集输出在 assembly/target。需要安装包请使用上方脚本。遇到依赖失败先检查代理、镜像 ID 和仓库访问权限。可在脚本最后附加 `-s dev/spark/ci-settings.xml`。离线运行需事先准备 Wrapper 及相同镜像来源的完整缓存。禁止通过跳过测试认定构建通过。

---

[下一步安装](installation.md) · [版本对照](../reference/compatibility.md)
