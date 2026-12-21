"""Refresh only named Markdown regions. Run with --check in CI."""
import argparse
import os
import re
from functools import cache

from extract import ROOT, fields, option_class, services, sources
from manual import BLOB, PAGES, checkout, documents, source
SQL = ROOT / "examples/sql"

# Short usage notes for unannotated legacy beans.
NOTES = dict(pair.split("=", 1) for pair in """
columns=有序列名数组，例如 ['id','amount']。星号选择全部列
sourceTempView=供 TRANSFORM 查询的临时视图，如 raw_orders
properties=properties. 前缀的扩展配置，按驱动核实
database=数据库名或 Redis 库号
databaseName=库名，例如 demo
schemaName=模式名，例如 public
catalogName=已配置的 Spark Catalog
tableName=源表或目标表，例如 orders
table=目标表前缀
username=连接用户引用
user=连接用户引用
password=口令引用，禁止明文
host=可从执行节点访问的主机
port=服务端口，按实例指定
jdbcUrl=无凭据的 JDBC URL
fetchsize=每轮拉取行数，按行宽调小
batchsize=每批写入行数，按事务大小调整
queryTimeout=查询超时秒数，0 交由驱动处理
condition=过滤表达式，如 id > 0
query=源查询，使用数据源方言
numPartitions=并行分片数，受连接预算约束
lowerBound=切分下界，不能替代过滤条件
upperBound=切分上界，不能替代过滤条件
pushDownPredicate=尝试下推过滤
pushDownAggregate=尝试下推聚合
pushDownLimit=尝试下推行数限制
preActions=写前语句，需单独审查副作用
postActions=写后语句，失败需核对已提交数据
isolationLevel=连接事务隔离级别，需驱动支持
format=文件格式，例如 PARQUET。Kafka 使用 text 或 json
paths=输入路径数组，至少一个有效路径
path=隔离输出路径
timestampFormat=时间戳解析或格式化模式
endpoint=服务端点，包含正确协议与区域
region=服务区域标识
accessKey=访问标识引用
accessKeyId=访问标识引用
secretKey=访问密钥引用
secretAccessKey=访问密钥引用
fsClientImpl=文件系统客户端实现类全名
sslEnabled=是否启用 TLS
connectionTimeout=连接超时时间，核对客户端单位
protocol=传输协议，按服务选择
sshPassphrase=SSH 私钥口令引用，必须外部提供
servers=以逗号分隔的 broker 地址与端口
topic=目标主题
assign=显式分区分配，与订阅互斥
subscribe=主题列表，与分区分配及模式互斥
subscribePattern=正则订阅，与显式主题互斥
failOnDataLoss=位点不可用时是否报错
startingTimestamp=起读时间戳，毫秒
maxTriggerDelay=触发最大等待时间
minPartitions=最少分区提示
groupIdPrefix=消费组名称前缀
kafkaGroupId=显式消费组标识，避免共享
includeHeaders=读取消息头
startingOffsetsByTimestampStrategy=时间戳无对应位点的处理策略
keyspace=键空间名
batchGroupingBufferSize=写入分组缓冲大小
batchGroupingKey=写入分组策略
batchSizeBytes=每批字节上限
batchSizeRows=每批记录数
concurrentLevel=写入一致性级别，按字段原名传入
concurrentReads=并发读取数
concurrentWrites=并发写入数
consistencyLevel=读取一致性级别
fetchSizeInRows=每页读取行数
ifNotExists=条件插入开关
ignoreNulls=是否忽略空值
metrics=是否收集指标
readsPerSec=每秒读取数限制
splitSizeInMB=分片大小，MB
throughputMBPerSec=吞吐限制，MB/s
timestamp=写入时间戳
ttl=过期时间，按服务核实单位
numRows=展示行数
vertical=是否逐行纵向展示
keyColumn=生成键的列名
timeout=连接超时毫秒数
maxPipelineSize=流水线批量上限
iteratorGroupingSize=迭代器分组大小
nodes=服务节点列表
resource=索引资源名
index=目标索引名
indexId=文档标识列
indexKey=索引键列
zookeeperQuorum=ZooKeeper 节点列表
warehouse=计算仓库名称
projectName=项目标识
partitionSpec=分区表达式
includeColumnList=是否显式包含列名
appId=应用标识引用
appSecret=应用密钥引用
sheetId=工作表 ID
""".strip().splitlines())


def replace(text, key, body):
    begin, end = (f"<!-- GENERATED:{key}:{side} -->" for side in ("BEGIN", "END"))
    if text.count(begin) != 1 or text.count(end) != 1 or text.index(begin) >= text.index(end):
        raise ValueError(f"invalid markers {key}")
    return text.split(begin)[0] + begin + "\n" + body.strip() + "\n" + end + text.split(end)[1]


@cache
def source_base(page=None):
    return BLOB + source(page) + "/"


def table(index, path):
    lines = [f"[{path.stem}]({source_base()}{path.relative_to(ROOT)})", "",
             "| 参数 | 类型 | 校验 | 初值 | 取值与用途 |", "| --- | --- | --- | --- | --- |"]
    for key, (kind, required, value, desc) in fields(index, path).items():
        if key == "truncate":
            desc = "每列截断字符数" if path.stem.startswith("Log") else "清空目标的高风险选项"
        if key == "sshPassphrase":
            value = "需替换"
        desc = desc or NOTES[key]
        desc = " ".join(desc.split()).replace("|", "&#124;").replace('`', "'")
        rule = ("非空" if required else "按场景")
        lines.append(f"| `{key}` | `{kind}` | {rule} | `{value}` | {desc} |")
    return "\n".join(lines)


def snapshot():
    rows = {}
    for line in (ROOT / "dev/release/plugins.md").read_text().splitlines()[9:]:
        if line.startswith("|") and not line.startswith("| ---"):
            name, a, b = map(str.strip, line.strip("|").split("|"))
            rows[name] = [a, b]
    return rows


def snippet(path):
    if path.suffix not in (".sql", ".json") or not path.resolve().is_relative_to(ROOT / "examples"):
        raise ValueError(path)
    return f"```{path.suffix[1:]}\n{path.read_text().strip()}\n```"


def refresh_links(text, page=None):
    return re.sub(r"(?<=\]\()" + re.escape(BLOB) + r"[a-f0-9]{40}/", source_base(page), text)


def pages():
    index, packages = sources(), snapshot()
    matrix = ["| 服务 | 源码方向 | Spark 3.5 | Spark 4.1 |", "| --- | --- | --- | --- |"]
    output = {}
    for name, directions in services().items():
        path = PAGES / (name + ".md")
        status = packages.get(name, ["—", "—"])
        label = " / ".join(sorted(directions, reverse=True)) if name != "feishu" else "注册异常"
        matrix.append(f"| [{name}]({name}.md) | {label} | {status[0]} | {status[1]} |")
        facts = (f"## 版本\n\nSpark 3.5 / Scala 2.12 · {status[0]}\n\n"
                 f"Spark 4.1 / Scala 2.13 · {status[1]}\n\n## 方向\n\n{label}")
        page = replace(path.read_text(), "service", facts)
        blocks = []
        for direction in ("source", "sink"):
            blocks.append("## " + direction.title())
            if direction not in directions or name == "feishu":
                blocks.append("注册异常，当前阻塞。" if name == "feishu" else "此服务未注册该方向。")
                continue
            blocks.append("校验列取自字段注解，初值取自声明。")
            for module, impl in directions[direction]:
                bean = option_class(index, impl)
                blocks += [f"### {direction.upper()} · {module}", table(index, bean)]
        output[path] = replace(page, "options", "\n\n".join(blocks))
    path = PAGES / "index.md"
    output[path] = replace(path.read_text(), "matrix", "\n".join(matrix))
    for path in [ROOT / "README.md", *documents()]:
        text = output.get(path) or path.read_text()
        if path != ROOT / "README.md":
            text = refresh_links(text, path)
        keys = re.findall(r"<!-- GENERATED:(examples/[^:]+):BEGIN -->", text)
        if keys != re.findall(r"<!-- GENERATED:(examples/[^:]+):END -->", text):
            raise ValueError(f"unpaired example markers in {path}")
        for key in keys:
            text = replace(text, key, snippet(ROOT / key))
        output[path] = text
    return output


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true", help="read-only check of locked website and README")
    mode.add_argument("--sync", action="store_true", help="update generated sections in the selected website")
    args = parser.parse_args()
    if args.sync:
        if not os.environ.get("DT_WEBSITE"):
            parser.error("set DT_WEBSITE to the website worktree to update")
    else:
        checkout()
    for file, content in pages().items():
        if content != file.read_text():
            if args.check or (file != ROOT / "README.md" and not args.sync):
                raise SystemExit(f"stale documentation {file}")
            file.write_text(content)
