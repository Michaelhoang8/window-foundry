"""Create two real broker-backed studies in a fresh, owned demo workspace."""

import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from foundry.runtime import Controller


def wait(controller, study, expected):
    deadline = time.monotonic() + 300
    while controller.status() is not None:
        if time.monotonic() > deadline:
            raise TimeoutError("Demo worker exceeded five minutes")
        time.sleep(0.15)
    snapshot = controller.store.snapshot(study)
    if snapshot["study"]["state"] != expected:
        raise RuntimeError(json.dumps(snapshot["study"]))
    print(json.dumps({"study": study, "state": expected, "counts": snapshot["counts"]}), flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--workspace", type=Path, default=ROOT / ".runtime/demo-final")
    args = parser.parse_args()
    if (args.workspace / "state.sqlite").exists():
        raise RuntimeError("Use a new workspace; existing demo state is never replaced")
    controller = Controller(args.workspace)
    try:
        for scenario, name, limit in [
            ("stress", "Calgary / late arrivals", 0),
            ("ordered", "Calgary / checkpoint inspection", 240),
        ]:
            study = controller.store.create(
                "demo-" + scenario,
                {
                    "name": name,
                    "scenario": scenario,
                    "window_hours": 6,
                    "lateness_hours": 6,
                    "disorder_hours": 2,
                },
            )["id"]
            controller.start(study, "produce")
            wait(controller, study, "ready")
            controller.start(study, "consume", limit=limit)
            wait(controller, study, "completed" if not limit else "paused")
    finally:
        controller.close()


if __name__ == "__main__":
    main()
