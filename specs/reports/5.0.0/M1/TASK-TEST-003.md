# TASK-TEST-003 · TR-TEST-003

实现提交 `2902ba07951c7f7927b4bee2d63bf40993fbd528`，设计 TDS-SPARK-002。

## 预期

独立工作目录和依赖缓存，串行及并行通过，单线失败保留日志并阻断。

## 实测

两种顺序共四次构建成功，每次 DistCp 两项测试通过，类扫描分别为 162911 和 156677。互斥 Profile 退出 1 并保留 build-3.5.log。

见 [日志摘录](build-results.txt) 和 [回放步骤](../../../../dev/spark/README.md)。JDK 17，独立 Maven 本地仓库，共用本机依赖镜像。并行运行 Wrapper clean verify，串行运行 build.sh。工作流检查 YAML、四组参数及 shell 语法。未推送，GitHub 托管环境、全新公网依赖下载与分支保护未验证。
