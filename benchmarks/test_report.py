import unittest

from report import compare


def sample(rate):
    return {
        "config": {"seed": 123},
        "narrow": [{"rows_s": rate} for _ in range(4)],
        "skewed": [{"rows_s": 100} for _ in range(4)],
    }


class RegressionTest(unittest.TestCase):
    def test_first(self):
        self.assertEqual(compare(sample(100)), "FIRST_BASELINE")

    def test_threshold(self):
        self.assertEqual(compare(sample(90), sample(100)), "NO_STABLE_REGRESSION")
        with self.assertRaisesRegex(ValueError, "investigation"):
            compare(sample(89), sample(100))
        self.assertEqual(
            compare(sample(89), sample(100), "injected 11% slowdown"), "INVESTIGATE"
        )

    def test_noise(self):
        current = sample(75)
        current["narrow"][2]["rows_s"] = 100
        self.assertEqual(compare(current, sample(100)), "NO_STABLE_REGRESSION")

    def test_config(self):
        current = sample(100)
        current["config"]["seed"] = 124
        with self.assertRaisesRegex(ValueError, "incomparable"):
            compare(current, sample(100))
