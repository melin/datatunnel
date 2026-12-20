# 构建离线验证包

在仓库根使用 JDK 17、Python 3.11 和两个独立的 Maven 缓存。输出路径需要不存在。脚本克隆当前提交，不包含未提交的工作树改动。

```sh
bash dev/release/build.sh 3.5 "$OUT/3.5" "$CACHE/3.5"
bash dev/release/build.sh 4.1 "$OUT/4.1" "$CACHE/4.1"
python3.11 -B dev/release/check.py "$OUT/3.5" "$OUT/4.1"
python3.11 -B dev/release/check.py "$OUT/4.1" "$OUT/3.5"
```

每条线的 dist 包含 Runtime tar.gz、独立 Connector ZIP、Maven SDK、LICENSE、release.json 和 SHA256SUMS。构建日志在同级 build.log。bundle 包含开发测试所用外部依赖，按 [依赖说明](DEPENDENCIES.md) 提供给隔离验证，不随 dist 分发。

check.py 只针对受信任的本地构建。先验证清单、SDK POM 和内嵌许可，使用空 HOME 安装并查询插件。注入另一条线的 ZIP、缺失依赖和额外核心 JAR，确认安装或复验失败。3.5 分别用 JDK 11、17 执行，4.1 用 JDK 17、21 执行。保留每次构建来源和摘要，重新构建必须重新验证。

开发版带 SNAPSHOT 后缀。自动生成的摘要用于完整性对照，不代表签名或发行批准。

## 安装演练

将上面的 check.py 换为 offline.py，执行同一矩阵。运行时只加载已安装的 spark、lib 与临时编译的 Smoke 检查类。测试 HELP、原生 SQL、DistCp、SQL 和 JSON JDBC 读写，以及依赖缺失、重复主键和丢失源表。使用独立 HOME 与临时目录，试跑后回收测试副本。

## Actions 候选集合

candidate.yml 可手动触发，仓库内修改工作流或 dev/release 的 PR 也执行构建验证。每条线先上传一日有效的 staging 构件和构建日志。汇总步骤只在两条线成功后运行，检查完整文件列表、项目许可、版本范围、构件摘要、POM 和 SDK 类内容。SDK JAR 归档时间戳可以不同，发布至 Maven 前必须指定唯一构件。七日有效的 candidate 构件包含两份 dist、日志与 lock.json，不会创建标签或 GitHub Release。

`python3.11 -B dev/release/test_collect.py BUILD35 BUILD41 COMMIT` 在副本中验证缺失构建、错误提交、损坏的日志、许可、ZIP 和摘要都会阻断汇总。
