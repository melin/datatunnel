"""The CI launcher may retry transport only, never Maven goals."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


class WrapperTest(unittest.TestCase):
    def test_retry_boundary(self):
        launcher = Path(__file__).with_name("build.sh").resolve()
        for fail_count, message, expected, status in (
            (2, "wget: Failed to fetch test", "VVVB", 42),
            (3, "curl: Failed to fetch test", "VVV", 31),
            (1, "checksum mismatch", "V", 31),
        ):
            with self.subTest(message=message), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                for name in ("git", "java", "sleep"):
                    exe = root / name
                    exe.write_text("#!/bin/sh\nexit 0\n")
                    exe.chmod(0o755)
                wrapper = root / "mvnw"
                wrapper.write_text(f"""#!/bin/sh
if [ "$1" = --version ]; then
  printf V >> calls
  if [ "$(wc -c < calls)" -le {fail_count} ]; then
    echo '{message}' >&2
    exit 31
  fi
  exit 0
fi
printf B >> calls
exit 42
""")
                wrapper.chmod(0o755)
                (root / "bin").symlink_to(root)
                env = dict(os.environ, PATH=tmp + os.pathsep + os.environ["PATH"], JAVA_HOME=tmp)
                run = subprocess.run(["bash", str(launcher), "3.5", "out", "repo"],
                                     cwd=tmp, env=env, capture_output=True, text=True)
                self.assertEqual(run.returncode, status, run.stderr)
                self.assertEqual((root / "calls").read_text(), expected)
                self.assertIn(message, (root / "out/build-3.5.log").read_text())
