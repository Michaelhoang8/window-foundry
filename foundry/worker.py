"""Separate owned process. Controller EOF fences abrupt parent disappearance."""

import argparse
import json
import os
import sys
import threading
import time
from pathlib import Path

from . import kafka
from .contract import Conflict
from .source import Catalog
from .store import Store


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["produce", "consume", "relay"])
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--study", required=True)
    parser.add_argument("--token", required=True)
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--rewind", action="store_true")
    parser.add_argument("--owned", action="store_true")
    parser.add_argument("--pause-after-commit", type=int)
    parser.add_argument("--pause-before-commit", type=int)
    parser.add_argument("--pause-before-publish-ack", choices=["input", "input-end", "side"])
    parser.add_argument("--marker", type=Path)
    args = parser.parse_args()
    if args.limit < 0 or args.limit > 20000:
        parser.error("limit must be 0–20000")
    if (
        args.pause_after_commit or args.pause_before_commit or args.pause_before_publish_ack
    ) and not args.marker:
        parser.error("Fault-drill gates require a fresh explicit marker path")
    if args.marker and args.marker.exists():
        parser.error("Fault-drill marker already exists")
    if args.owned:
        if os.read(sys.stdin.fileno(), 6) != b"START\n":
            raise SystemExit(70)

        def watch_parent():
            try:
                while os.read(sys.stdin.fileno(), 1):
                    pass
            finally:
                os._exit(71)

        threading.Thread(target=watch_parent, daemon=True).start()
    catalog = Catalog()

    def pause_at(phase, result):
        payload = {
            "pid": os.getpid(),
            "study": args.study,
            "token": args.token,
            "phase": phase,
            "result": result,
        }
        temporary = args.marker.with_suffix(".writing")
        temporary.write_text(json.dumps(payload), encoding="utf-8", newline="\n")
        temporary.replace(args.marker)
        while True:
            time.sleep(0.1)

    pending_count = 0

    def before_commit(phase, result):
        nonlocal pending_count
        pending_count += 1
        if args.pause_before_commit == pending_count:
            pause_at(phase, {**result, "count": pending_count})

    def before_ack(phase, result):
        selected_end = (
            args.pause_before_publish_ack == "input-end"
            and phase == "before-input-ack"
            and result.get("label") == "finite-replay-end"
        )
        if selected_end or phase == "before-" + str(args.pause_before_publish_ack) + "-ack":
            pause_at(phase, result)

    store = Store(
        args.database, catalog, checkpoint=before_commit if args.pause_before_commit else None
    )

    def checkpoint(count, result):
        if args.pause_after_commit == count:
            pause_at("after-input-commit", {"count": count, **result})

    try:
        if args.mode == "produce":
            kafka.publish(store, args.study, args.token, before_ack=before_ack)
        elif args.mode == "consume":
            kafka.consume(
                store,
                args.study,
                args.token,
                limit=args.limit,
                rewind=args.rewind,
                after_commit=checkpoint,
                before_side_ack=before_ack,
            )
        else:
            kafka.relay(store, args.study, args.token, before_ack=before_ack)
            _, parts = store.progress(args.study)
            store.finish(
                args.study,
                args.token,
                "completed" if all(p["closed"] for p in parts) else "paused",
            )
    except Exception as error:
        try:
            store.finish(args.study, args.token, "error", str(error)[:1000])
        except Conflict:
            pass
        print(json.dumps({"error": str(error)}), flush=True)
        raise SystemExit(1) from error


if __name__ == "__main__":
    main()
