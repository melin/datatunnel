# 批处理集成验证

仅使用临时本地 Docker 数据库。下列测试实例无密码，只绑定回环地址，在隔离主机运行，退出即清理。先按同目录说明冻结对应 Spark 产物，设置 JAVA_HOME、BUNDLE。每个 Spark 和 JDK 组合单独执行一次。

```bash
set -eu
mysql=$(docker run -d --rm -e MYSQL_ALLOW_EMPTY_PASSWORD=yes -e MYSQL_ROOT_HOST=% -e MYSQL_DATABASE=m5 -p 127.0.0.1::3306 mysql:8.0 --local-infile=1)
trap 'docker stop "$mysql" ${pg:+"$pg"}' EXIT
pg=$(docker run -d --rm -e POSTGRES_HOST_AUTH_METHOD=trust -e POSTGRES_DB=m5 -p 127.0.0.1::5432 postgres:16)
for i in {1..60}; do
  if docker exec "$mysql" mysql -h127.0.0.1 -uroot m5 -e 'select 1' && docker exec "$pg" pg_isready -h127.0.0.1 -U postgres -d m5; then break; fi
  sleep 2
done
bash dev/spark/batch.sh "$BUNDLE" "$(docker port "$mysql" 3306 | cut -d: -f2)" "$(docker port "$pg" 5432 | cut -d: -f2)"
```

MySQL APPEND 使用普通批次，重复主键应报错。UPSERT 更新冲突行。显式 BULKINSERT 使用 LOAD DATA LOCAL INFILE REPLACE，允许替换，不得作为纯追加的自动优化。PostgreSQL COPY 的失败范围是一个分区的单次尝试，其他分区可能已经提交。出现 SQLState 22003 时核对目标和分区记录，不能将整批记为成功。

ShardChecks 断言同一键可来自不同表，dt_meta_table 保留旧版限定名和引号。空匹配时核对目标未变。
