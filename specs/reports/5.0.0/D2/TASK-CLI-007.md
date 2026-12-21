# TASK-CLI-007 · 用独立Java启动器兼容历史作业协议

需求 FR-CLI-006，设计 TDS-CLI-006，验收 AC-FR-CLI-006-01。

实现提交 6156c4ba3a4c95eef42fdb9b0fbe1148131d291c

预期保留版本、诊断、插件、作业命令和失败分类，未确认提交不得重放。

Spark 3.5.8 的 JDK 11/17、4.1.2 的 JDK 17/21 均以本地 Spark 和独立 H2 库对照 SQL、JSON，核对表内容、输入摘要和作业报告。故障注入覆盖退出码 2/3/4/5，成功为 0。

使用 JDK 17 运行 `./mvnw -o -pl cli -am test`。在每个运行环境设置 SPARK_HOME 与 JAVA_HOME，运行 `python3.11 -B dev/distribution/differential.py OLD NEW`、`python3.11 -B dev/distribution/identity.py OLD NEW` 和 `bash dev/distribution/protocol.sh NEW`。OLD 是旧协议夹具，NEW 是测试展开目录。差分仅剔除作业随机 runId。H2 文件在每次运行间隔离，保持相同 URL，包含 Unicode 与空格。插件比较规范名、方向和摘要。诊断比较身份和必需检查，布局相关路径与提示分别核对。模拟丢失回执、缺失成功报告、计数差异、取消和输入错误，均只启动一次。

评审确认外置 H2 只经 --jars 会造成写入失败，已补充 Driver 的类路径。首次身份测试误用了缺少 commit 的早期 4.1 暂存目录，改用包含完整身份的新包复测。验证覆盖开发构件，候选发行与远端门禁另行记录。未实测外部商业驱动和集群。
