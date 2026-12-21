"""Extract registered services and Java option fields without loading plugins."""
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[2]


def services():
    result = {}
    for path in sorted(ROOT.glob("connectors/*/src/main/resources/META-INF/services/com.superior.datatunnel.api.DataTunnel*")):
        direction = path.name.split("DataTunnel")[-1].lower()
        if direction not in ("source", "sink"):
            raise ValueError(path)
        for raw in path.read_text().splitlines():
            line = raw.split("#")[0].strip()
            if line:
                name, impl = map(str.strip, line.split("="))
                module = path.relative_to(ROOT).parts[1]
                result.setdefault(name, {}).setdefault(direction, []).append((module, impl))
    return dict(sorted(result.items()))


def sources():
    result = {}
    for pattern in ("api/src/main/**/*.java", "connectors/*/src/main/**/*.java",
                    "connectors/*/src/main/**/*.scala"):
        for path in ROOT.glob(pattern):
            text = path.read_text()
            package = re.search(r"^package ([\w.]+)", text, re.M)
            if package:
                result[package[1] + "." + path.stem] = path
    return result


def option_class(index, impl):
    body = index[impl].read_text()
    match = re.search(r"getOptionClass[^{}]*?(?:return\s+|classOf\[)(\w+)", body.replace("{", " "))
    if not match:
        raise ValueError(impl)
    return lookup(index, match[1], body)


def lookup(index, name, body):
    matches = [key for key in index if key.endswith("." + name)]
    if len(matches) != 1:
        matches = [key for key in matches if key in body]
    key, = matches
    return index[key]


FIELD = re.compile(
    r"^\s*((?:@\w+(?:\([^;]*?\))?\s+)*)private\s+(?:final\s+)?"
    r"([\w.\[\]]+(?:<[^;]+?>)?)\s+(\w+)\s*(?:=\s*([^;]*))?;", re.M)


def fields(index, path):
    body = re.sub(r"/\*.*?\*/|^\s*//[^\n]*", "", path.read_text(), flags=re.S | re.M)
    parent = re.search(r"class \w+ extends (\w+)", body)
    result = fields(index, lookup(index, parent[1], body)) if parent else {}
    for annotation, kind, name, default in FIELD.findall(body):
        if name in ("dataSourceType", "cteSql"):
            continue
        desc = re.search(r'@OptionDesc\(\s*"(.*?)"\s*\)', annotation, re.S)
        required = bool(re.search(r"@Not(Null|Blank|Empty)", annotation))
        value = default or {"boolean": "false", "int": "0", "long": "0"}.get(kind, "—")
        result[name] = (kind, required, value, re.sub(r'"\s*\+\s*"', '', desc[1]) if desc else "")
    return result
