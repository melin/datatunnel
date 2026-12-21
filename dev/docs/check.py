"""Offline documentation checks. No database, secret resolution or network access."""
import json
from functools import cache
import re
from urllib.parse import unquote
from xml.etree import ElementTree

from generate import ROOT, SQL, pages, services, source_base
from manual import BLOB, DOCS, PAGES, SITE, checkout, git, site_path, source

SECRET = re.compile(
    r"""(?i)\b(?:password|passwd|accessKey(?:Id)?|secret(?:Access)?Key|appSecret|token|sshPassphrase)\b["']?\s*[:=]\s*["']?([^"'\s,;)]+)""")
LINK = re.compile(r"!?\[[^\]\n]*\]\(([^)\s]+)(?:\s+[^)]*)?\)")


def sections(name, text):
    expected = "简介 版本 方向 安装 依赖 驱动 Source Sink 类型 示例 性能 安全 FAQ 验证".split()
    if re.findall(r"^## (.+)$", text, re.M) != expected:
        raise ValueError(f"invalid service sections {name}")


def safe(text):
    for value in SECRET.findall(text):
        if not re.fullmatch(r"\$\{[\w.]+\}", value):
            raise ValueError("use a secret reference")
    if re.search(r"://[^/\s]+:[^/\s]+@", text):
        raise ValueError("credentials in URL")


@cache
def source_files(sha):
    return set(git(ROOT, "ls-tree", "-r", "--name-only", sha).splitlines())


def links(path, text):
    count = 0
    prose = re.sub(r"```.*?```|`[^`\n]+`", "", text, flags=re.S)
    for link in LINK.findall(prose):
        name, _, anchor = unquote(link).partition("#")
        if name.startswith("https://melin.github.io/datatunnel-website/"):
            target = site_path(name)
        elif name.startswith(BLOB):
            prefix = source_base(path)
            if not name.startswith(prefix):
                raise ValueError(f"incorrect source revision: {link}")
            relative = name[len(prefix):]
            if relative not in source_files(source(path)):
                raise ValueError(f"missing file in referenced revision: {link}")
            target = (ROOT / relative).resolve()
        elif name.startswith(("https://", "http://", "mailto:")):
            continue
        else:
            base = DOCS if path.is_relative_to(DOCS) else ROOT
            target = (path.parent / name).resolve() if name else path.resolve()
            if not target.is_relative_to(base):
                raise ValueError(f"link outside documentation root: {link}")
        if not target.is_file():
            raise ValueError(f"broken link {path} -> {link}")
        if anchor:
            titles = re.findall(r"^#+ (.*)$", target.read_text(), re.M)
            slugs = [re.sub(r"[^\w -]", "", t).lower().replace(" ", "-") for t in titles]
            if anchor not in slugs:
                raise ValueError(f"broken anchor {path} -> {link}")
        count += 1
    return count


def unique(pairs):
    if len(pairs) != len(dict(pairs)):
        raise ValueError("duplicate JSON key")
    return dict(pairs)


def validate(path, text, expected):
    if text != expected:
        raise ValueError(f"outdated generated section in {path}")
    if text.count("```") % 2 or text.count("<!-- GENERATED:") != 2 * text.count(":BEGIN -->"):
        raise ValueError(f"unbalanced blocks in {path}")
    safe(text)
    if path.parent in (PAGES, DOCS / "sql", DOCS / "examples") or path == ROOT / "README.md":
        for match in re.finditer(r"```sql\n(.*?)```", text, re.S):
            if re.search(r"(?i)\b(DATATUNNEL|DISTCP|EXPORT TABLE)\b", match[1]):
                if not text[:match.start()].endswith(":BEGIN -->\n"):
                    raise ValueError(f"untracked SQL example in {path}")
    for data in re.findall(r"```json\n(.*?)```", text, re.S):
        json.loads(data, object_pairs_hook=unique)
    return links(path, text)


def check():
    if (ROOT / "doc").exists() or (ROOT / "build.md").exists():
        raise ValueError("obsolete user entry")
    checkout()
    if any(p.name != "planning" for p in (ROOT / "docs").iterdir() if not p.name.startswith(".")):
        raise ValueError("user manuals belong in datatunnel-website")
    files = pages()
    count = sum(validate(path, path.read_text(), body) for path, body in files.items())
    for entry in [ROOT / "examples/datasets/README.md", ROOT / "docs/planning/README.md",
                  *ROOT.glob("connectors/*/[Rr][Ee][Aa][Dd][Mm][Ee].md")]:
        count += links(entry, entry.read_text())
    pom = ElementTree.parse(ROOT / "pom.xml")
    readme = (ROOT / "README.md").read_text()
    if f"[用户手册]({SITE})" not in readme:
        raise ValueError("missing manual entry")
    for version in [pom.findtext("{*}version"), *(e.text for name in ("spark.version", "scala.version")
                    for e in pom.findall(".//{*}properties/{*}" + name))]:
        if version not in readme or version not in (DOCS / "reference/compatibility.md").read_text():
            raise ValueError(f"missing version {version}")
    registered = services()
    if {p.stem for p in PAGES.glob("*.md")} != set(registered) | {"index", "jdbc"}:
        raise ValueError("service pages differ from SPI")
    for name, directions in registered.items():
        body = files[PAGES / (name + ".md")]
        sections(name, body)
        for direction in directions:
            if name == "feishu" and "注册" in body and "阻塞" in body:
                continue
            key = f"examples/sql/{name}/{direction}.sql"
            if f"GENERATED:{key}:BEGIN" not in body:
                raise ValueError(f"missing {key}")
            if f"{direction.upper()}('{name}')" not in (ROOT / key).read_text():
                raise ValueError(f"wrong direction {key}")
    for path in [*(ROOT / "examples/json").glob("*.json"), *(ROOT / "examples/conf").glob("*.json")]:
        safe(path.read_text())
        json.loads(path.read_text(), object_pairs_hook=unique)
    sql = list(SQL.rglob("*.sql"))
    content = "\n".join(files.values())
    for path in sql:
        safe(path.read_text())
        if f"GENERATED:{path.relative_to(ROOT)}:BEGIN" not in content:
            raise ValueError(f"unreferenced SQL {path}")
    print(f"{len(files)} pages, {count} local links, {len(registered)} services, {len(sql)} SQL files")


if __name__ == "__main__":
    check()
