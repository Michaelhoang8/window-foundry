"""Mutate retained real-run evidence; the independent reducer must reject it."""

import copy
import unittest
from pathlib import Path

from scripts.verify import read, verify

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / "docs/validation/qualification"


class VerifierMutationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.study = read(EVIDENCE / "recovered-stress.json.gz")
        cls.side = read(EVIDENCE / "recovered-stress-late-topic.json.gz")

    def rejected(self, change, side_change=None):
        study, side = copy.deepcopy(self.study), copy.deepcopy(self.side)
        change(study)
        if side_change:
            side_change(side)
        with self.assertRaises(ValueError):
            verify(study, side=side)

    def test_complete_retained_run_passes(self):
        report = verify(self.study, side=self.side)
        self.assertEqual(report["unique_observations"], 8777)
        self.assertEqual(report["receipts"], 9110)

    def test_wrong_aggregate_rejected(self):
        self.rejected(lambda v: v["windows"][0].update(total=999999))

    def test_removed_receipt_rejected(self):
        self.rejected(lambda v: v["receipts"].pop(100))

    def test_wrong_watermark_decision_rejected(self):
        self.rejected(lambda v: v["receipts"][30].update(watermark=0))

    def test_undrained_capture_rejected(self):
        self.rejected(lambda v: v["partitions"][0].update(captured_high=4500))

    def test_source_identity_rejected(self):
        self.rejected(lambda v: v["study"].update(source_sha="0" * 64))

    def test_missing_method_inventory_rejected(self):
        self.rejected(lambda v: v["implementation"].pop("foundry/store.py"))

    def test_wrong_ack_offset_rejected(self):
        self.rejected(lambda v: v["side_outbox"][0].update(ack_offset=101))

    def test_changed_side_body_rejected(self):
        self.rejected(lambda v: None, lambda v: v["records"][0].update(body="{}"))

    def test_changed_side_topic_identity_rejected(self):
        self.rejected(lambda v: None, lambda v: v.update(topic_id="replaced"))


if __name__ == "__main__":
    unittest.main()
