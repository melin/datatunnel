import unittest

from compare import CASES, compare


class NativeDiffTest(unittest.TestCase):
    def test_equal_and_unapproved(self):
        baseline = "".join(name + "\tparsePlan\t" + ("2:22" if name == "invalid" else "[]") + "\n"
                           for name in CASES)
        compare(baseline, baseline)
        for before, after in [("2:22", "2:23"), ("2:22", "1:22"),
                              ("parsePlan", "extension"), ("[]", "[1]")]:
            with self.subTest(change=after), self.assertRaisesRegex(ValueError, "unapproved"):
                compare(baseline, baseline.replace(before, after, 1))
        with self.assertRaisesRegex(ValueError, "incomplete"):
            compare("", "")
