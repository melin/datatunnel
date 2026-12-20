# 双线构建验证

两条线使用 JDK 17 清洁构建，校验、安装、诊断与离线演练均通过。无跨线混装。

构建基线 000af49479f3703db0ddb405823dd1bddaf44e42，开发分支未改业务 Java、Scala 或 POM。使用 Wrapper、Python 3.11 与隔离的预热缓存。首次离线执行时仓库 ID 不匹配，切回缓存来源镜像后运行 build.sh，执行 check.py、diagnose.py、offline.py，分别交换两线参数。仅计本地构建。

## 3.5

```text
cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30  LICENSE
eac37aef45fe5c05326ea1f43dfa708d873e699eacdbd220b5078b2d3a0af49f  datatunnel-5.0.0-SNAPSHOT-spark3.5-scala2.12-connectors.zip
3959f00707f35be3e41201f68266af161644e95a5e5751129e1bdf39fe938c71  datatunnel-5.0.0-SNAPSHOT-spark3.5-scala2.12.tar.gz
415e775c05a4688f8555de4e7afe9bcff036463eb134304ced78495aefa2ea53  maven/com/superior/datatunnel/datatunnel-sdk/5.0.0-SNAPSHOT/datatunnel-sdk-5.0.0-SNAPSHOT.jar
adea044012bb6f5f6b9adb53b117578b5d9afd903fc265f4a506b33bf2a1d327  maven/com/superior/datatunnel/datatunnel-sdk/5.0.0-SNAPSHOT/datatunnel-sdk-5.0.0-SNAPSHOT.pom
257728192b2b797887af0cec03a7d4919ee6e72fc5fb691898bcf7c6fd3568f3  release.json
```

## 4.1

```text
cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30  LICENSE
ce0047a2883766b5c2b3ee8aef07cb88637638032c7b982327d3e37e5e776d79  datatunnel-5.0.0-SNAPSHOT-spark4.1-scala2.13-connectors.zip
7e7d381225c91dc557a29f052e1164f61e3187e693a8dae33674dde30808cc9e  datatunnel-5.0.0-SNAPSHOT-spark4.1-scala2.13.tar.gz
587ce7b60f4e4ba4a97042cfa933af07241427fe7eaa3455ebf1e8fe7571b639  maven/com/superior/datatunnel/datatunnel-sdk/5.0.0-SNAPSHOT/datatunnel-sdk-5.0.0-SNAPSHOT.jar
adea044012bb6f5f6b9adb53b117578b5d9afd903fc265f4a506b33bf2a1d327  maven/com/superior/datatunnel/datatunnel-sdk/5.0.0-SNAPSHOT/datatunnel-sdk-5.0.0-SNAPSHOT.pom
4b84c0b3a836129f04b638eab423f03f879504ed96b16cf73f82e710dca7e0ca  release.json
```
