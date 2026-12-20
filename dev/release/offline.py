"""Exercise installed HELP, native SQL, distributed copy and JDBC without a checkout on the classpath."""
import os
from pathlib import Path
import sys
import tempfile

from check import check

if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as work:
        build, other = [Path(v).resolve() for v in sys.argv[1:3]]
        root, invoke = check(build, other, Path(work))
        dev = Path(__file__).resolve().parents[1]
        java = Path(os.environ["JAVA_HOME"]) / "bin"
        cp = ".:spark/*:lib/*"
        invoke(java / "javac", "-proc:none", "-cp", cp, "-d", ".", dev / "spark/Smoke.java")
        line = "3.5" if list(root.glob("spark/spark-core_2.12-3.5*.jar")) else "4.1"
        opens = ["--add-opens=java.base/" + name + "=ALL-UNNAMED"
                 for name in ("sun.nio.ch", "java.nio", "java.lang.invoke", "java.util")]
        print(invoke(java / "java", *opens, "-cp", cp, "Smoke", line))
        print(invoke(sys.executable, "-B", dev / "cli/check.py", root))
