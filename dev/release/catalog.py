"""Render or check the locked packages' discovery matrix, without certification claims."""
import json
from pathlib import Path
import sys
import tempfile

from check import check
from collect import collect


def render(builds):
    lock = json.loads(Path("specs/reports/5.0.0/M6/rc1-local.json").read_text())
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        for line, build in builds.items():
            (tmp / line).symlink_to(build)
        assert collect(tmp, lock["commit"]) == lock
    catalog = {}
    for line, other in (("3.5", "4.1"), ("4.1", "3.5")):
        with tempfile.TemporaryDirectory() as work:
            root, invoke = check(builds[line], builds[other], Path(work))
            version = json.loads(invoke("bin/datatunnel", "version"))
            assert version["commit"] == lock["commit"]
            for plugin in json.loads(invoke("bin/datatunnel", "plugins", "list"))["plugins"]:
                entries = []
                for direction, info in plugin["directions"].items():
                    assert info["certification"] == "UNVERIFIED"
                    source = info["source"]
                    assert (root / "lib" / source).is_file()
                    entries.append(f'{direction} ({info["status"]})')
                catalog.setdefault(plugin["name"], {})[line] = " / ".join(entries)
    output = ["# 5.0.0 内部试跑包插件清单", "",
              f'构建提交 `{lock["commit"]}`。按安装包中的服务名和方向展示，所有条目均未签署正式认证。',
              "DISCOVERED 表示发现服务，MISSING_DRIVER 表示缺少匹配驱动，空缺表示该包未发现对应服务。",
              "OSS、Doris 和 StarRocks 仍待真实环境验证。Kafka 仅维护普通消息，不支持 CDC。", "",
              "安装与依赖见 [构建指南](README.md) 和 [许可清单说明](DEPENDENCIES.md)。切换前请阅读 [迁移指南](../../docs/planning/14-migration-guide.md)。", "",
              "| 服务名 | Spark 3.5 / Scala 2.12 | Spark 4.1 / Scala 2.13 |",
              "| --- | --- | --- |"]
    for name, versions in sorted(catalog.items()):
        output.append(f'| {name} | {versions.get("3.5", "—")} | {versions.get("4.1", "—")} |')
    return "\n".join(output) + "\n"


if __name__ == "__main__":
    page = Path(__file__).with_name("plugins.md")
    content = render(dict(zip(("3.5", "4.1"), [Path(arg).resolve() for arg in sys.argv[1:3]])))
    if sys.argv[3:] == ["--write"]:
        page.write_text(content)
    elif page.read_text() != content:
        sys.exit("plugin documentation differs from the locked artifacts")
