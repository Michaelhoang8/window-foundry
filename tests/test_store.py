import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from foundry.contract import Conflict
from foundry.runtime import WorkspaceLock
from foundry.source import START
from foundry.store import Store


class FixtureCatalog:
    """Small authored records exercise nulls/flags absent from the selected TEMP series."""

    sha = "a" * 64

    def __init__(self):
        self.records = {}
        for index in range(50):
            identifier = f"fixture-{index:03d}"
            self.records[identifier] = {
                "id": identifier,
                "station": "fixture",
                "time": START + index * 3600,
                "utc": "fixture",
                "local": "fixture",
                "temperature": None if index == 4 else index - 20,
                "flag": "M" if index == 4 else None,
                "feature_sha256": "f" * 64,
            }


CONFIG = {
    "name": "Fixture boundary",
    "scenario": "stress",
    "window_hours": 6,
    "lateness_hours": 6,
    "disorder_hours": 2,
}


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "state.sqlite"
        self.catalog = FixtureCatalog()
        self.store = Store(self.path, self.catalog)
        self.study = self.store.create("fixture-one", CONFIG)["id"]
        self.token = self.store.begin(self.study, "produce")
        self.offsets = [0, 0]

    def tearDown(self):
        self.temp.cleanup()

    def rows(self):
        with self.store.connect() as db:
            return [
                dict(r)
                for r in db.execute(
                    "SELECT * FROM deliveries WHERE study=? ORDER BY seq", (self.study,)
                )
            ]

    def apply(self, row, offset=None):
        part = row["partition"]
        actual = self.offsets[part] if offset is None else offset
        result = self.store.apply(
            self.study,
            self.token,
            part,
            actual,
            str(row["seq"]).encode(),
            row["body"].encode(),
        )
        if offset is None:
            self.offsets[part] += 1
        return result

    def test_concurrent_creation_has_one_immutable_plan(self):
        with ThreadPoolExecutor(max_workers=12) as pool:
            values = list(
                pool.map(lambda _: self.store.create("fixture-one", CONFIG)["id"], range(24))
            )
        self.assertEqual(set(values), {self.study})
        with self.assertRaises(Conflict):
            self.store.create("fixture-one", {**CONFIG, "lateness_hours": 0})
        self.assertEqual(len(self.store.list()), 1)

    def test_receipts_projection_and_offsets_commit_together(self):
        first = self.rows()[0]
        before = self.store.snapshot(self.study, True)
        with self.store.connect() as db:
            db.execute(
                "CREATE TRIGGER fail_checkpoint BEFORE UPDATE ON partitions BEGIN SELECT RAISE(ABORT,'injected storage fault'); END"
            )
        with self.assertRaises(Exception):
            self.apply(first)
        after = self.store.snapshot(self.study, True)
        for field in [
            "receipts",
            "windows",
            "observations",
            "partitions",
            "side_outbox",
        ]:
            self.assertEqual(before[field], after[field])

    def test_offset_retry_and_event_duplicate_do_not_increment(self):
        first = self.rows()[0]
        self.apply(first)
        snapshot = self.store.snapshot(self.study, True)
        result = self.apply(first, offset=0)
        self.assertEqual(result["disposition"], "checkpointed-replay")
        self.assertEqual(snapshot["windows"], self.store.snapshot(self.study)["windows"])
        self.apply(first)
        self.assertEqual(
            self.store.snapshot(self.study)["counts"],
            {"on-time": 1, "duplicate-delivery": 1},
        )

    def test_offset_gap_changed_bytes_and_generation_fail_closed(self):
        first = self.rows()[0]
        with self.assertRaises(Conflict):
            self.apply(first, offset=3)
        self.apply(first)
        with self.assertRaises(Conflict):
            self.store.apply(
                self.study,
                self.token,
                first["partition"],
                0,
                str(first["seq"]).encode(),
                b"changed",
            )
        self.store.pause(self.study)
        with self.assertRaises(Conflict):
            self.apply(self.rows()[1])
        self.assertEqual(len(self.store.snapshot(self.study)["observations"]), 1)

    def test_idle_partition_holds_min_watermark_and_end_releases_it(self):
        rows = self.rows()
        for row in rows:
            if row["partition"] == 0:
                self.apply(row)
        snapshot = self.store.snapshot(self.study)
        self.assertEqual(snapshot["study"]["watermark"], START)
        self.assertEqual([p["closed"] for p in snapshot["partitions"]], [1, 0])
        for row in rows:
            if row["partition"] == 1:
                self.apply(row)
        snapshot = self.store.snapshot(self.study)
        self.assertTrue(all(p["closed"] for p in snapshot["partitions"]))
        self.assertTrue(all(w["state"] == "final" for w in snapshot["windows"]))
        self.assertEqual(snapshot["counts"]["quarantine"], 3)

    def test_null_quality_is_counted_without_zero_temperature(self):
        rows = self.rows()
        target = next(r for r in rows if '"id":"fixture-004"' in r["body"])
        self.apply(target)
        window = self.store.snapshot(self.study)["windows"][0]
        self.assertEqual(
            (
                window["count"],
                window["valid"],
                window["total"],
                window["minimum"],
                window["maximum"],
                window["flagged"],
            ),
            (1, 0, 0, None, None, 1),
        )

    def test_end_before_deliveries_is_quarantined_not_final(self):
        end = next(r for r in self.rows() if r["label"] == "finite-replay-end")
        result = self.apply(end)
        self.assertEqual(result["disposition"], "quarantine")
        self.assertFalse(any(p["closed"] for p in self.store.snapshot(self.study)["partitions"]))

    def test_restart_retains_offsets_and_marks_live_token_interrupted(self):
        self.apply(self.rows()[0])
        fresh = Store(self.path, self.catalog)
        fresh.recover()
        value = fresh.snapshot(self.study)
        self.assertEqual(value["study"]["state"], "interrupted")
        self.assertEqual(sum(p["next_offset"] for p in value["partitions"]), 1)
        with self.assertRaises(Conflict):
            self.apply(self.rows()[1])

    def test_topic_identity_cannot_change(self):
        self.store.bind(self.study, self.token, "cluster", "topic", "late")
        self.store.bind(self.study, self.token, "cluster", "topic", "late")
        with self.assertRaises(Conflict):
            self.store.bind(self.study, self.token, "cluster", "replacement", "late")

    def test_exact_expiration_boundary_has_no_window_effect(self):
        first = self.rows()[0]
        with self.store.connect(True) as db:
            db.execute("UPDATE studies SET watermark=? WHERE id=?", (START + 12 * 3600, self.study))
        self.assertEqual(self.apply(first)["disposition"], "expired")
        snapshot = self.store.snapshot(self.study, True)
        self.assertEqual(snapshot["windows"], [])
        self.assertEqual(len(snapshot["side_outbox"]), 1)

    def test_completion_rejects_unconsumed_physical_tail(self):
        rows = self.rows()
        for row in rows:
            self.store.acknowledge(
                self.study, self.token, row["seq"], row["partition"], self.offsets[row["partition"]]
            )
            self.apply(row)
        for index, row in enumerate(self.store.side_pending(self.study)):
            self.store.side_ack(self.study, self.token, row["id"], index)
        self.store.capture(
            self.study, self.token, {0: (0, self.offsets[0] + 1), 1: (0, self.offsets[1])}
        )
        with self.assertRaises(Conflict):
            self.store.finish(self.study, self.token, "completed")
        end = next(r for r in rows if r["label"] == "finite-replay-end" and r["partition"] == 0)
        before = self.store.snapshot(self.study, True)
        self.assertEqual(self.apply(end)["disposition"], "duplicate-delivery")
        after = self.store.snapshot(self.study, True)
        self.assertEqual(before["windows"], after["windows"])
        self.assertEqual(before["side_outbox"], after["side_outbox"])
        self.store.finish(self.study, self.token, "completed")

    def test_capture_rejects_lost_acknowledged_suffix(self):
        first = self.rows()[0]
        self.store.acknowledge(self.study, self.token, first["seq"], first["partition"], 5)
        with self.assertRaises(Conflict):
            self.store.capture(self.study, self.token, {0: (0, 5), 1: (0, 0)})

    def test_workspace_lock_is_exclusive_and_releases(self):
        path = Path(self.temp.name) / "owner.lock"
        first = WorkspaceLock(path)
        try:
            with self.assertRaises(Conflict):
                WorkspaceLock(path)
        finally:
            first.close()
        second = WorkspaceLock(path)
        second.close()


if __name__ == "__main__":
    unittest.main()
