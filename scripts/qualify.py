"""Actual Kafka process/broker fault qualification in a new isolated workspace."""

import argparse
import gzip
import json
import os
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from foundry.identity import LOADED
from foundry.kafka import consumer, inspect_side
from foundry.runtime import Controller, child_environment, child_interpreter
from scripts.verify import verify


def pack(path, value):
    path.write_bytes(gzip.compress((json.dumps(value, indent=2) + "\n").encode(), mtime=0))


def wait_until(predicate, timeout, message):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.1)
    raise TimeoutError(message)


class Drill:
    def __init__(self, workspace, output):
        self.controller = Controller(workspace)
        self.store = self.controller.store
        self.output = output
        self.children = []
        self.events = []
        self.broker_stopped = False

    def record(self, event, **data):
        item = {"at": datetime.now(timezone.utc).isoformat(), "event": event, **data}
        self.events.append(item)
        print(json.dumps(item), flush=True)

    def spawn(self, study, mode, *extra):
        token = self.store.begin(study, mode)
        log = open(self.controller.workspace / f"drill-{token}.log", "wb")
        process = subprocess.Popen(
            [
                child_interpreter(),
                "-B",
                "-m",
                "foundry.worker",
                mode,
                "--database",
                str(self.store.path),
                "--study",
                study,
                "--token",
                token,
                "--owned",
                *extra,
            ],
            cwd=ROOT,
            stdin=subprocess.PIPE,
            stdout=log,
            stderr=subprocess.STDOUT,
            env=child_environment(),
            creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        )
        self.children.append((process, log))
        process.stdin.write(b"START\n")
        process.stdin.flush()
        return process, token

    def join(self, process, timeout=240):
        try:
            code = process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=10)
            raise
        if not process.stdin.closed:
            process.stdin.close()
        next(log for child, log in self.children if child is process).close()
        return code

    def run(self, study, mode, expected, *extra):
        process, _ = self.spawn(study, mode, *extra)
        code = self.join(process)
        state = self.store.snapshot(study)["study"]
        if state["state"] != expected:
            raise AssertionError(f"Worker {mode} exited {code}: {state}")
        self.record(
            "worker-completed", mode=mode, state=state["state"], pid=process.pid, exit_code=code
        )

    def gated(self, study, mode, argument, value=None, owner_eof=False):
        marker = self.controller.workspace / f"gate-{uuid.uuid4().hex}.json"
        extra = [argument] + ([] if value is None else [str(value)]) + ["--marker", str(marker)]
        process, token = self.spawn(study, mode, *extra)

        def marker_ready():
            if process.poll() is not None:
                raise RuntimeError(f"Gated worker exited early: {process.returncode}")
            return marker.exists()

        wait_until(marker_ready, 180, "Fault marker not reached")
        observed = json.loads(marker.read_bytes())
        assert (
            observed["token"] == token
            and observed["study"] == study
            and observed["pid"] == process.pid
        )
        before = self.store.snapshot(study, full=True)
        if owner_eof:
            process.stdin.close()
        else:
            process.kill()
        code = self.join(process, 10)
        if owner_eof:
            assert code == 71
        self.store.recover()
        after = self.store.snapshot(study, full=True)
        assert before["receipts"] == after["receipts"] and before["windows"] == after["windows"]
        assert before["partitions"] == after["partitions"]
        self.record(
            "owned-stdin-eof" if owner_eof else "forced-process-kill",
            gate=observed,
            exit_code=code,
            durable_receipts=len(after["receipts"]),
            offsets=[p["next_offset"] for p in after["partitions"]],
            acknowledged=after["publication"]["acknowledged"],
            side_acknowledged=after["late_output"]["acknowledged"],
        )
        return after, observed

    def export(self, study, name, include_side=False):
        value = self.store.snapshot(study, full=True)
        side = inspect_side(self.store, study) if include_side else None
        report = verify(value, side=side)
        pack(self.output / f"{name}.json.gz", value)
        if side is not None:
            pack(self.output / f"{name}-late-topic.json.gz", side)
        (self.output / f"{name}-oracle.json").write_text(
            json.dumps(report, indent=2) + "\n", encoding="utf-8", newline="\n"
        )
        self.record("independent-oracle", **report)
        return value

    def broker(self, action):
        result = subprocess.run(
            [sys.executable, "scripts/broker.py", action],
            cwd=ROOT,
            check=True,
            capture_output=True,
            text=True,
            timeout=40,
        )
        self.record("owned-broker-" + action, output=result.stdout)
        self.broker_stopped = action in {"kill", "stop"}

    def close(self):
        for process, log in self.children:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=10)
            if process.stdin and not process.stdin.closed:
                process.stdin.close()
            log.close()
        self.controller.close()
        if self.broker_stopped:
            self.broker("start")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--broker-restart",
        action="store_true",
        help="Kill/restart only the explicitly owned development broker",
    )
    args = parser.parse_args()
    if args.workspace.exists() or args.output.exists():
        parser.error("Qualification requires new workspace and output directories")
    args.output.mkdir(parents=True)
    drill = Drill(args.workspace, args.output)
    config = {
        "name": "Qualification / fault recovery",
        "scenario": "stress",
        "window_hours": 6,
        "lateness_hours": 6,
        "disorder_hours": 2,
    }
    try:
        study = drill.store.create("qualification-stress", config)["id"]
        before, marker = drill.gated(
            study, "produce", "--pause-before-publish-ack", "input", owner_eof=True
        )
        assert before["publication"]["acknowledged"] == 0 and marker["phase"] == "before-input-ack"
        end_ack, end_marker = drill.gated(
            study, "produce", "--pause-before-publish-ack", "input-end"
        )
        assert end_marker["result"]["label"] == "finite-replay-end"
        assert end_ack["publication"]["acknowledged"] < end_ack["publication"]["planned"]
        drill.run(study, "produce", "ready")
        before, _ = drill.gated(study, "consume", "--pause-before-commit", 33)
        assert len(before["receipts"]) == 32
        drill.export(study, "before-commit-recovery")
        before, _ = drill.gated(study, "consume", "--pause-after-commit", 256)
        assert len(before["receipts"]) == 288
        from confluent_kafka import TopicPartition

        client = consumer(study)
        try:
            committed = client.committed(
                [TopicPartition(before["study"]["topic"], p) for p in range(2)], timeout=8
            )
        finally:
            client.close()
        actual = [item.offset for item in committed]
        local = [part["next_offset"] for part in before["partitions"]]
        assert all(a <= b for a, b in zip(actual, local, strict=True)) and actual != local
        drill.record("sqlite-ahead-of-kafka-group", group_offsets=actual, sqlite_next_offsets=local)
        drill.export(study, "after-commit-recovery")
        if args.broker_restart:
            identities = [
                before["study"][name] for name in ["cluster_id", "topic_id", "late_topic_id"]
            ]
            drill.broker("kill")
            drill.run(study, "consume", "error")
            failed = drill.store.snapshot(study, full=True)
            assert (
                failed["receipts"] == before["receipts"]
                and failed["partitions"] == before["partitions"]
            )
            drill.record(
                "actual-broker-unavailable",
                error=failed["study"]["error"],
                unchanged_receipts=len(failed["receipts"]),
            )
            drill.broker("start")
            from confluent_kafka.admin import AdminClient

            def ready():
                try:
                    return (
                        AdminClient({"bootstrap.servers": "127.0.0.1:19110", "log_level": 0})
                        .list_topics(timeout=1)
                        .cluster_id
                    )
                except Exception:
                    return False

            wait_until(ready, 30, "Owned broker did not recover")
            assert [
                drill.store.progress(study)[0][name]
                for name in ["cluster_id", "topic_id", "late_topic_id"]
            ] == identities
        # All input effects commit; kill before the first side-output ACK enters
        # SQLite. Restart must deliver the remaining effects, possibly twice.
        before, marker = drill.gated(study, "consume", "--pause-before-publish-ack", "side")
        assert (
            all(p["closed"] for p in before["partitions"]) and marker["phase"] == "before-side-ack"
        )
        assert before["late_output"]["acknowledged"] == 0
        drill.run(study, "consume", "completed")
        final = drill.export(study, "recovered-stress", include_side=True)
        assert final["counts"].get("duplicate-delivery", 0) > 0
        end_receipts = [r for r in final["receipts"] if r["disposition"] == "end"]
        assert any(
            r["disposition"] == "duplicate-delivery"
            and any(
                e["partition"] == r["partition"] and r["offset"] > e["offset"] for e in end_receipts
            )
            for r in final["receipts"]
        )
        assert all(p["next_offset"] == p["captured_high"] for p in final["partitions"])
        drill.record(
            "trailing-duplicate-end-drained",
            captured_highs=[p["captured_high"] for p in final["partitions"]],
            checkpoints=[p["next_offset"] for p in final["partitions"]],
        )
        side = json.loads(
            gzip.decompress((args.output / "recovered-stress-late-topic.json.gz").read_bytes())
        )
        assert len(side["records"]) > len(final["side_outbox"])
        # Re-read the actual retained Kafka input from offset zero. No new
        # receipt, aggregate, observed lateness or late outbox effect is allowed.
        drill.run(study, "consume", "completed", "--rewind")
        replay = drill.store.snapshot(study, full=True)
        for field in ["receipts", "windows", "observations", "side_outbox", "quarantine"]:
            assert final[field] == replay[field], field
        drill.record(
            "full-kafka-rewind",
            records_read=sum(p["next_offset"] for p in final["partitions"]),
            changed_database_effects=0,
        )
        drill.export(study, "replayed-stress", include_side=True)
        baseline = drill.store.create(
            "qualification-ordered",
            {**config, "name": "Qualification / chronological", "scenario": "ordered"},
        )["id"]
        drill.run(baseline, "produce", "ready")
        drill.run(baseline, "consume", "completed")
        ordered = drill.export(baseline, "ordered", include_side=True)
        assert ordered["counts"] == {"end": 2, "on-time": 8777}
        report = {
            "schema": 1,
            "finished_at": datetime.now(timezone.utc).isoformat(),
            "implementation": LOADED,
            "events": drill.events,
            "broker_restart_exercised": args.broker_restart,
            "scope": "Actual local Kafka protocol, separate owned worker process kills, SQLite transaction recovery, real broker process restart and original-source oracle. This is not power-loss/fsync testing, multi-broker HA, Flink execution, or a production latency benchmark.",
        }
        (args.output / "qualification.json").write_text(
            json.dumps(report, indent=2) + "\n", encoding="utf-8", newline="\n"
        )
    finally:
        drill.close()


if __name__ == "__main__":
    main()
