"""Check direction-specific discovery on a disposable installation."""
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import zipfile


def check(bundle, root):
    launcher = root / "bin/datatunnel"
    launcher.parent.mkdir()
    shutil.copy2(bundle / "bin/datatunnel", launcher)
    lib = root / "lib"
    lib.mkdir()
    for jar in (bundle / "lib").glob("*.jar"):
        (lib / jar.name).symlink_to(jar)
    (root / "spark").symlink_to(bundle / "spark")
    script = Path(__file__).resolve().parents[1] / "plugin/build.sh"
    api, = lib.glob("datatunnel-api-*.jar")
    line = api.name.split("-spark-")[1].split("_")[0]
    subprocess.run(["bash", script, line, api, root / "spark", lib], check=True)

    def invoke(ok=True):
        child = subprocess.run([launcher, "plugins", "list"], capture_output=True, text=True)
        result = json.loads(child.stdout)
        if not ok:
            assert child.returncode != 0 and result["state"] != "SUCCEEDED", child
            return
        assert child.returncode == 0, child
        entries = {item["name"]: item for item in result["plugins"]}
        assert list(entries) == sorted(entries) and len(entries) == len(result["plugins"])
        assert entries["sample"]["aliases"] == ["demo-read"]
        assert list(entries["sample"]["directions"]) == ["READ"]
        assert list(entries["log"]["directions"]) == ["WRITE"]
        for item in entries["mysql"]["directions"].values():
            assert item["version"] != "UNKNOWN" and item["source"].startswith("datatunnel-connector-jdbc")
            assert item["certification"] == "UNVERIFIED"
        return entries

    assert invoke()["mysql"]["directions"]["READ"]["status"] == "DISCOVERED"
    driver, = lib.glob("mysql-connector-j-*.jar")
    driver.unlink()
    assert invoke()["mysql"]["directions"]["WRITE"]["status"] == "MISSING_DRIVER"
    with zipfile.ZipFile(lib / "collision.jar", "w") as jar:
        jar.writestr("META-INF/services/com.superior.datatunnel.api.DataTunnelSource",
                     "demo-read=test.Conflict")
    invoke(False)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as work:
        check(Path(sys.argv[1]).resolve(), Path(work))
