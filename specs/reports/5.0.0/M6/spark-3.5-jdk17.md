# spark-3.5-jdk17 内部试跑记录

提交 `e06170690580397b6b65bb578d32f84624d43ac5`，构件索引 `sha256:eb479c5ccc9d6338135e59b8cc6b954b68b6392a39fb3320be116bf8dff72f98`。使用 dev/release 的 offline.py、diagnose.py、migration.py 和 dev/cli 的 profiles.py、plugins.py，命令见对应 README。下列为脱敏断言输出。INVALID 为错误定义，两个 FAILED 依次为重复主键和缺失源表，均是预期故障。未认证外部服务。

## 离线安装、读写、故障与配置隔离

```text
java version "17.0.13" 2024-10-15 LTS
verified e06170690580397b6b65bb578d32f84624d43ac5 3.5.8 com.superior.datatunnel:datatunnel-sdk:5.0.0-SNAPSHOT 27
SMOKE 3.5.8 17 3.3.4 2.12.18
run bad.json INVALID
validate orders.sql SUCCEEDED
explain orders.sql SUCCEEDED
run orders.sql SUCCEEDED
validate orders.json SUCCEEDED
explain orders.json SUCCEEDED
run orders.json SUCCEEDED
run orders.json FAILED
run orders.json FAILED
PROFILES_OK
PLUGINS_OK
SUCCESS
```

## 环境诊断和版本身份

```text
verified e06170690580397b6b65bb578d32f84624d43ac5 3.5.8 com.superior.datatunnel:datatunnel-sdk:5.0.0-SNAPSHOT 27
SUCCESS
```

## 历史任务与单写切换

```text
verified e06170690580397b6b65bb578d32f84624d43ac5 3.5.8 com.superior.datatunnel:datatunnel-sdk:5.0.0-SNAPSHOT 27
committed 1 old ef760578a3f8620952fd8350c9b1a8997ddb16bb3dbe833634967906f3098af6
committed 2 new ef760578a3f8620952fd8350c9b1a8997ddb16bb3dbe833634967906f3098af6
committed 3 old ef760578a3f8620952fd8350c9b1a8997ddb16bb3dbe833634967906f3098af6
frozen last_ok=3 pending=4 target=1
SUCCESS
```
