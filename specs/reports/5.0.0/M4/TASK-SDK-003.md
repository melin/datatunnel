# TASK-SDK-003 · TR-SDK-001

实现提交 `89799b74fffc16227b3ac186155c436a5e516fa1`，设计 TDS-SDK-001。

## 预期

独立构建、离线安装并运行读取 TCK，核对无需编译 Core，真实读到样本行。将仅读插件作为目标，核对认证拒绝写入方向。

## 实测

build.sh 仅传已编译 API 与 Spark 库。certify.sh 在空目录安装 sample.jar 并核对来源，独立进程读取 41、42 两行。WRITE、无服务描述和缺实现类全部拒绝。

macOS arm64 本地 Spark 3.5.8 × JDK 11/17、4.1.2 × JDK 17/21。使用隔离目录编译并优先加载变更类，完整构件可用 bash dev/spark/verify.sh LINE BUNDLE 重放。未在 GitHub 或生产环境执行 M4。 重放步骤见 dev/plugin/README.md。该 TCK 只认证本例读方向。
