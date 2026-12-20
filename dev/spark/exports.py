"""Read the fixture independently of Spark and the JDBC provider."""
import csv
import json
from pathlib import Path
from xml.etree import ElementTree
from zipfile import ZipFile


def lines(suffix):
    part, = Path("ordered." + suffix).glob("part-*")
    return part.read_text(encoding="utf-8").splitlines()


values = ["A,北", "B&<南>"]
expected = [["caption"], *[[value] for value in values]]
with ZipFile("ordered.xlsx") as workbook:
    sheet = ElementTree.fromstring(workbook.read("xl/worksheets/sheet1.xml"))
    rows = [[c.findtext("{*}is/{*}t") for c in row] for row in sheet.findall(".//{*}row")]
checks = {
    "csv": (list(csv.reader(lines("csv"))), expected),
    "txt": (lines("txt"), values),
    "json": ([json.loads(line) for line in lines("json")], [{"caption": v} for v in values]),
    "xlsx": (rows, expected),
}
for name, (actual, wanted) in checks.items():
    if actual != wanted:
        raise ValueError(f"{name}: {actual!r} != {wanted!r}")
    print(f"PASS {name} rows={len(actual)}")
