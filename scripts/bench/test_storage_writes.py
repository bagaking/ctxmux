from copy import deepcopy
import unittest

from storage_writes import write_verdict


class SustainedWriteGateTest(unittest.TestCase):
    def setUp(self):
        self.before = {"runs": 2, "monotonic": 100.0, "original_bytes": 30,
                       "owner": {"pid": 7, "start_ticks": 99, "write_bytes": 4096,
                                 "cancelled_write_bytes": 0}}
        self.after = deepcopy(self.before)
        self.after.update(monotonic=101.0, original_bytes=10030)
        self.after["owner"]["write_bytes"] += 30000

    def test_budget_applies_to_exact_counters_and_keeps_cancellations_separate(self):
        self.assertEqual(write_verdict(self.before, self.after, 2)["status"], "pass")
        self.after["owner"]["write_bytes"] += 1
        self.after["owner"]["cancelled_write_bytes"] += 1
        self.assertEqual(write_verdict(self.before, self.after, 2)["status"], "fail")

    def test_owner_replacement_cannot_qualify(self):
        self.after["owner"]["start_ticks"] += 1
        with self.assertRaisesRegex(ValueError, "owner changed"):
            write_verdict(self.before, self.after, 2)

    def test_reduced_or_unchanged_commit_window_cannot_qualify(self):
        with self.assertRaisesRegex(ValueError, "original population"):
            write_verdict(self.before, self.after, 3)
        self.after["original_bytes"] = self.before["original_bytes"]
        with self.assertRaisesRegex(ValueError, "positive committed"):
            write_verdict(self.before, self.after, 2)

    def test_time_and_counter_regressions_cannot_qualify(self):
        self.after["monotonic"] = self.before["monotonic"]
        with self.assertRaisesRegex(ValueError, "measured time window"):
            write_verdict(self.before, self.after, 2)
        self.after["monotonic"] += 1
        self.after["owner"]["write_bytes"] = 0
        with self.assertRaisesRegex(ValueError, "went backwards"):
            write_verdict(self.before, self.after, 2)
