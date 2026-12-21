import hashlib
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

from distribution_proof import CASES, LINES, verify


class Proof(unittest.TestCase):
    def test_matrix(self):
        rev = "a" * 40
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            receipts = []
            for line, (scala, jdks) in LINES.items():
                folder = root / "builds" / ("standard-" + line)
                folder.mkdir(parents=True)
                (folder / "revision").write_text(rev)
                base = f"datatunnel-test-spark-{line}_{scala}"
                archive = folder / (base + ".tar.gz")
                with tarfile.open(archive, "w:gz") as tar:
                    body = json.dumps(dict(commit=rev, line=line, spark=line + ".0", scala=scala + ".0")).encode()
                    entry = tarfile.TarInfo(base + "/release.json")
                    entry.size = len(body)
                    tar.addfile(entry, io.BytesIO(body))
                sha = hashlib.sha256(archive.read_bytes()).hexdigest()
                for jdk in jdks:
                    proof = root / "proofs" / f"distribution-proof-{line}-{jdk}" / "cases"
                    proof.parent.mkdir(parents=True)
                    proof.write_text("".join(f"{rev} {line} {jdk} {sha} {case} success\n" for case in CASES))
                    receipts.append(proof)
            verify(root, rev)
            for path in receipts:
                original = path.read_text()
                rows = original.splitlines(True)
                for bad in ("", original + rows[0], *("".join(rows[:i] + rows[i+1:]) for i in range(len(rows))),
                            *(original.replace(field, "invalid", 1) for field in rows[0].split()),
                            *(original.replace("success", s, 1) for s in ("cancelled", "skipped", "failure"))):
                    path.write_text(bad)
                    with self.assertRaises(ValueError):
                        verify(root, rev)
                path.write_text(original)
            with self.assertRaises(ValueError):
                verify(root, "b" * 40)
            archive.write_bytes(archive.read_bytes() + b"changed")
            with self.assertRaises(ValueError):
                verify(root, rev)
