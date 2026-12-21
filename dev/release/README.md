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

## 迁移试跑

[本地 RC1 试跑清单](../../specs/reports/5.0.0/M6/rc1-local.json) 锁定首轮内部验证构件。它们仍是 SNAPSHOT，没有签名、标签或公开发行。切换其他构件须重新试跑。旧侧使用 [M0.2 归档](../compat/matrix.md) 和 JDK 17，保持原有 Spark 3.5 线。新侧用当前 JAVA_HOME 运行。先核对两份 dist/SHA256SUMS 的校验值，再执行以下命令。

```sh
OLD_JAVA_HOME=/path/to/jdk17 python3.11 -B dev/release/migration.py BUILD OTHER OLD_TAR BUILD35/bundle NEW_RECORD.sqlite
```

脚本固定 83037e8e 的五个历史场景。四项向 Log 写入，两行测试输入含空值，一项仅解析。分别验证两个独立进程的实际输出与同一预期完全匹配。SQLite 中演练本地调度切换，按批次核对键值和凭证。前三批依次由旧、新、旧实例写入，第四批仅落一行模拟丢失回执。保留数据库，不覆盖旧记录。该演练不代表线上数据库或分布式协调器已迁移。

## 内部候选检查

使用 tools/requirements 的 Python 环境，执行 `tools/requirements/.venv/bin/python -B dev/release/audit.py target/m6-rc1`。目录按 3.5 和 4.1 分开，每份包含 build.log 和 dist。核对锁定提交、构件和日志摘要，以及四组环境的 scope 记录，再运行 FRS release-check。任一缺口以 3 退出。通过仅表示可提交发布评审。

执行 `tools/requirements/.venv/bin/python -B dev/release/test_audit.py target/m6-rc1` 在内存副本中逐项移除环境、替换摘要和提交、注入不同日志指纹。M5 延期决策见 [研发记录](../../docs/planning/dev-decisions.md)，仅适用于独立研发。OSS、Doris、StarRocks 暂无对应的正式认证。

## 对照插件文档

使用 JDK 17 执行 `python3.11 -B dev/release/catalog.py BUILD35 BUILD41`，从两套已锁定的安装包分别执行 version 和 plugins list，对照 [服务名和方向](plugins.md)。仅在审核新的安装包和锁定清单后添加 `--write` 重建页面。没有实测证据的组合不得由发现结果推断为已认证。

## D2 发行基准

研发机固定硬件、JDK、Spark、CPU 和内存配额，停止并发负载，预热两线 Maven 依赖。使用受信任的本地构建，在仓库根执行。为每组选择新输出文件，设置 JAVA_HOME 与 SPARK_HOME。

```bash
python3.11 -B dev/release/baseline.py "$ARCHIVE" "$RESULT" --resources "$LIMITS" --samples 20
python3.11 -B dev/release/baseline.py "$ARCHIVE" "$BUILD_RESULT" --resources "$LIMITS" --samples 20 --builds
```

启动按 3.5 + JDK 11/17 与 4.1 + JDK 17/21 分别记录。冷组每次使用新工作目录和用户目录，暖组预跑一次并复用目录，均启动新 JVM，不清系统页缓存。原始单位为毫秒。少于 20 个样本不计算 P95。体积按十进制 MB，CLI 私有库统计解压后文件，标准包统计压缩文件。超限记录 warnings，禁用依赖或命令失败直接退出。

构建仅用 JDK 17，在本地克隆检出包中记录的提交。所有构建使用离线依赖，排除下载时间。分别测 clean package、预构建后增量、跳测、CLI 模块、离线 clean verify、另一线预构建后切回。预构建时间不计。可用 --settings 指定本地全局配置。--previous 只比较环境和采样参数一致的完整记录，超过 20% 告警。complete 为 false 时只作为局部观测。归档前复核主机标识，禁止向 JVM 选项传入凭据。

### 中断恢复与比较

每个计时样本成功后，工具在输出目录写入临时文件并原子替换 JSON。只允许一个进程写同一文件。中断后保留原包与输出，核对负载没有明显变化，在原命令后追加 `--resume`。例如恢复启动及构建采集可执行

```bash
python3.11 -B dev/release/baseline.py "$ARCHIVE" "$BUILD_RESULT" --resources "$LIMITS" --samples 20 --builds --resume
```

恢复时对照包摘要、发布元数据、主机与 JVM 参数摘要、JDK、Spark 运行文件、资源说明、采样参数和对照文件。仅补齐缺失次数，暖组重新预热，缓存和切线场景仍先做预构建。旧格式、环境变化或输出损坏时应保留原始记录并换新路径重测。手工更换资源限额时同步更新 LIMITS，工具不会替操作者隔离其他负载。

- `startup_complete` 表示十组启动样本已采满，`builds_complete` 表示六组构建样本已采满。两者都成立才有 `complete=true`，不代表正式发行验收通过。
- `comparison` 为 initial、different-environment 或 incomplete 时不计算构建回退。matched 只使用完整原始样本重新计算 P95，忽略历史汇总值。匹配环境但样本非法时直接拒绝。
- 中断时只统计已采满的组。对照文件和运行目录不要使用密钥、令牌或个人信息。
