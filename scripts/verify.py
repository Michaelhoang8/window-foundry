"""Independent source/receipt reducer. It imports no application modules."""

import argparse
import gzip
import hashlib
import json
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
START = 1704067200
END = 1735689600
LOGIC = {
    "foundry/contract.py",
    "foundry/source.py",
    "foundry/store.py",
    "foundry/kafka.py",
    "foundry/runtime.py",
    "foundry/worker.py",
    "foundry/identity.py",
}


def check(condition, message):
    if not condition:
        raise ValueError(message)


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def encode(value):
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    )


def read(path):
    raw = Path(path).read_bytes()
    return json.loads(gzip.decompress(raw) if str(path).endswith(".gz") else raw)


def public_source(folder):
    folder = Path(folder)
    manifest_raw = (folder / "manifest.json").read_bytes()
    manifest = json.loads(manifest_raw)
    source_hash = digest(manifest_raw)
    records = []
    offset = 0
    for page in manifest["pages"]:
        packed = (folder / page["file"]).read_bytes()
        check(
            digest(packed) == page["sha256"] and len(packed) == page["bytes"],
            "Source page hash/size mismatch",
        )
        raw = gzip.decompress(packed)
        check(digest(raw) == page["raw_sha256"], "Original response hash mismatch")
        document = json.loads(raw)
        exact_document = json.loads(raw, parse_float=Decimal)
        check(page["offset"] == offset, "Source page offset gap")
        check(
            len(document["features"]) == page["rows"] == document["numberReturned"],
            "Publisher returned-count mismatch",
        )
        check(document["numberMatched"] == manifest["rows"], "Publisher matched count changed")
        for feature, precise in zip(document["features"], exact_document["features"], strict=True):
            p, exact = feature["properties"], precise["properties"]
            stamp = datetime.strptime(p["UTC_DATE"], "%Y-%m-%dT%H:%M:%S").replace(
                tzinfo=timezone.utc
            )
            time = int(stamp.timestamp())
            check(START <= time < END and time % 3600 == 0, "UTC time escaped selection")
            check(
                [p["UTC_YEAR"], p["UTC_MONTH"], p["UTC_DAY"]]
                == [stamp.year, stamp.month, stamp.day],
                "UTC components mismatch",
            )
            check(
                feature["id"] == p["ID"] and p["CLIMATE_IDENTIFIER"] == "3031094",
                "Source identity mismatch",
            )
            if exact["TEMP"] is None:
                value = None
            else:
                fraction = Decimal(exact["TEMP"]).as_integer_ratio()
                numerator, denominator = fraction[0] * 10, fraction[1]
                check(numerator % denominator == 0, "Non-integral source temperature tenth")
                value = numerator // denominator
            records.append(
                {
                    "id": feature["id"],
                    "station": "3031094",
                    "utc": p["UTC_DATE"],
                    "time": time,
                    "local": p["LOCAL_DATE"],
                    "temperature": value,
                    "flag": p["TEMP_FLAG"],
                    "feature_sha256": digest(encode(feature).encode()),
                }
            )
        offset += page["rows"]
    check(offset == manifest["rows"] == 8777, "Source selection incomplete")
    check(len({r["id"] for r in records}) == len(records), "Duplicate source IDs")
    times = [r["time"] for r in records]
    check(times == sorted(set(times)), "Source timestamps duplicated or unsorted")
    missing = sorted(set(range(START, END, 3600)) - set(times))
    check(len(missing) == 7, "Expected seven retained missing UTC hours")
    return source_hash, records, missing


def expected_plan(study, config, source_hash, records):
    arrivals = []
    for index, record in enumerate(records):
        hours = (
            0
            if config["scenario"] == "ordered"
            else 18
            if index % 37 == 9
            else 8
            if index % 11 == 4
            else 0
        )
        part = int(digest(record["id"].encode())[:8], 16) % 2
        arrivals.append((record["time"] + hours * 3600, index * 2, part, record, "observation"))
        if config["scenario"] == "stress" and index % 41 == 5:
            arrivals.append(
                (
                    record["time"] + (hours + 1) * 3600,
                    index * 2 + 1,
                    part,
                    record,
                    "duplicate-fixture",
                )
            )
    arrivals.sort(key=lambda row: row[:2])
    rows = [
        {"arrival": arrival, "partition": part, "observation": observation, "label": label}
        for arrival, _, part, observation, label in arrivals
    ]
    if config["scenario"] == "stress":
        for i, body in enumerate(['{"schema":1,"schema":2}', "null", '{"temperature":"NaN"}']):
            rows.insert(
                30 + 40 * i,
                {
                    "arrival": START + 36 * 3600,
                    "partition": i % 2,
                    "label": "malformed-fixture",
                    "malformed_body": body,
                },
            )
    for part in range(2):
        rows.append({"arrival": END + 24 * 3600, "partition": part, "label": "finite-replay-end"})
    plan = {}
    for seq, row in enumerate(rows, 1):
        if row["label"] == "malformed-fixture":
            body = row["malformed_body"]
        else:
            item = {"schema": 1, "study": study, "delivery": seq, "source_sha256": source_hash}
            if row["label"] == "finite-replay-end":
                item.update(kind="end", partition=row["partition"])
            else:
                item.update(kind="observation", observation=row["observation"])
            body = encode(item)
        plan[seq] = {**row, "body": body, "sha": digest(body.encode()), "seq": seq}
    return plan


def verify(document, source_folder=ROOT / "sources/eccc", side=None, check_current=True):
    required = {
        "schema",
        "implementation",
        "study",
        "partitions",
        "counts",
        "publication",
        "late_output",
        "windows",
        "observations",
        "receipts",
        "actions",
        "quarantine",
        "deliveries",
        "side_outbox",
    }
    check(set(document) == required and document["schema"] == 1, "Export schema/inventory mismatch")
    study = document["study"]
    identifier = study["id"]
    config = study["config"]
    check(
        set(config) == {"name", "scenario", "window_hours", "lateness_hours", "disorder_hours"},
        "Configuration fields differ",
    )
    check(config["scenario"] in {"ordered", "delayed", "stress"}, "Unknown scenario")
    check(
        type(config["window_hours"]) is int and config["window_hours"] in [3, 6, 12, 24],
        "Invalid width",
    )
    for name, maximum in [("lateness_hours", 24), ("disorder_hours", 12)]:
        check(type(config[name]) is int and 0 <= config[name] <= maximum, "Invalid time policy")
    check(set(document["implementation"]) == LOGIC, "Implementation inventory differs")
    check(
        digest(encode(document["implementation"]).encode()) == study["implementation_sha"],
        "Implementation digest differs",
    )
    if check_current:
        for name, expected in document["implementation"].items():
            check(
                digest((ROOT / name).read_bytes()) == expected, "Processing source changed: " + name
            )
    source_hash, records, missing = public_source(source_folder)
    check(source_hash == study["source_sha"], "Study source identity differs")
    plan = expected_plan(identifier, config, source_hash, records)
    check(len(document["deliveries"]) == len(plan), "Publication plan incomplete")
    for actual, expected in zip(document["deliveries"], plan.values(), strict=True):
        for name in ["seq", "partition", "arrival", "label", "body", "sha"]:
            check(
                actual[name] == expected[name],
                f"Publication plan differs at {actual.get('seq')} / {name}",
            )
        check(actual["study"] == identifier, "Delivery study differs")
        if actual["ack_offset"] is not None:
            check(
                type(actual["ack_offset"]) is int and actual["ack_offset"] >= 0,
                "Invalid acknowledged offset",
            )
    width, grace, lag = [
        config[field] * 3600 for field in ["window_hours", "lateness_hours", "disorder_hours"]
    ]
    offsets, maxima, closed = [0, 0], [None, None], [False, False]
    watermark = START
    seen_deliveries, seen_events, windows, outbox = set(), {}, {}, {}
    counts = Counter()
    last_sequence = 0
    for receipt in document["receipts"]:
        check(receipt["sequence"] > last_sequence, "Receipt sequence not increasing")
        last_sequence = receipt["sequence"]
        part = receipt["partition"]
        check(type(part) is int and part in [0, 1], "Invalid input partition")
        check(receipt["offset"] == offsets[part], "Input offset gap/duplicate")
        offsets[part] += 1
        seq = receipt["delivery"]
        check(seq in plan, "Receipt has no immutable planned delivery")
        delivery = plan[seq]
        check(
            delivery["partition"] == part and delivery["sha"] == receipt["body_sha"],
            "Receipt/source binding differs",
        )
        check(receipt["key_hex"] == str(seq).encode().hex(), "Receipt Kafka key differs")
        check(receipt["watermark"] == watermark, "Arrival watermark differs")
        observation = None
        if seq in seen_deliveries:
            decision = "duplicate-delivery"
        else:
            seen_deliveries.add(seq)
            check(not closed[part], "New delivery after validated partition end")
            if delivery["label"] == "malformed-fixture":
                decision = "quarantine"
                check(bool(receipt["reason"]), "Malformed record lacks rejection reason")
            elif delivery["label"] == "finite-replay-end":
                check(
                    all(
                        key in seen_deliveries
                        for key, value in plan.items()
                        if value["partition"] == part
                    ),
                    "End precedes expected deliveries",
                )
                decision = "end"
                closed[part] = True
            else:
                observation = delivery["observation"]
                event_id, stamp, value = (
                    observation["id"],
                    observation["time"],
                    observation["temperature"],
                )
                start = stamp - stamp % width
                if event_id in seen_events:
                    decision = "duplicate-event"
                else:
                    decision = (
                        "expired"
                        if start + width + grace <= watermark
                        else "late"
                        if stamp < watermark
                        else "on-time"
                    )
                    maxima[part] = stamp if maxima[part] is None else max(maxima[part], stamp)
                    seen_events[event_id] = {
                        "study": identifier,
                        "source_id": event_id,
                        "receipt": receipt["sequence"],
                        "event_time": stamp,
                        "temperature": value,
                        "flag": observation["flag"],
                        "start": start,
                        "disposition": decision,
                        "watermark": watermark,
                    }
                    if decision != "expired":
                        window = windows.setdefault(
                            start,
                            {
                                "study": identifier,
                                "start": start,
                                "count": 0,
                                "valid": 0,
                                "total": 0,
                                "minimum": None,
                                "maximum": None,
                                "late": 0,
                                "flagged": 0,
                            },
                        )
                        window["count"] += 1
                        window["late"] += decision == "late"
                        window["flagged"] += observation["flag"] is not None
                        if value is not None:
                            window["valid"] += 1
                            window["total"] += value
                            window["minimum"] = (
                                value
                                if window["minimum"] is None
                                else min(window["minimum"], value)
                            )
                            window["maximum"] = (
                                value
                                if window["maximum"] is None
                                else max(window["maximum"], value)
                            )
                    if decision in ["late", "expired"]:
                        outbox[event_id] = encode(
                            {
                                "schema": 1,
                                "id": event_id,
                                "study": identifier,
                                "disposition": decision,
                                "observation": observation,
                                "arrival_watermark": watermark,
                                "input_partition": part,
                                "input_offset": receipt["offset"],
                            }
                        )
        check(decision == receipt["disposition"], "Receipt disposition differs")
        for field, expected in [
            ("source_id", observation["id"] if observation else None),
            ("event_time", observation["time"] if observation else None),
            ("temperature", observation["temperature"] if observation else None),
        ]:
            check(receipt[field] == expected, "Receipt observation field differs: " + field)
        clocks = [
            END + width + grace
            if closed[p]
            else START
            if maxima[p] is None
            else max(START, maxima[p] - lag)
            for p in range(2)
        ]
        watermark = max(watermark, min(clocks))
        check(receipt["after_watermark"] == watermark, "Resulting watermark differs")
        counts[decision] += 1
    check(
        study["watermark"] == watermark and document["counts"] == dict(counts),
        "Final watermark/counts differ",
    )
    check(len(document["partitions"]) == 2, "Partition inventory differs")
    for p, row in enumerate(document["partitions"]):
        check(
            (
                row["partition"],
                row["study"],
                row["next_offset"],
                row["max_event"],
                bool(row["closed"]),
            )
            == (p, identifier, offsets[p], maxima[p], closed[p]),
            "Checkpoint does not match receipts",
        )
        check(
            row["broker_commit"] is None or 0 <= row["broker_commit"] <= offsets[p],
            "Broker commit precedes durable local effects",
        )
    for window in windows.values():
        window["end"] = window["start"] + width
        window["final_at"] = window["end"] + grace
        window["state"] = (
            "final"
            if watermark >= window["final_at"]
            else "grace"
            if watermark >= window["end"]
            else "open"
        )
    check(
        document["windows"] == sorted(windows.values(), key=lambda x: x["start"]),
        "Window aggregate/state differs",
    )
    check(
        document["observations"] == sorted(seen_events.values(), key=lambda x: x["event_time"]),
        "Unique observations differ",
    )
    check(
        document["quarantine"]
        == [r for r in document["receipts"] if r["disposition"] == "quarantine"],
        "Quarantine projection differs",
    )
    check(
        {row["id"]: row["body"] for row in document["side_outbox"]} == outbox,
        "Late outbox effects differ",
    )
    check(len(document["side_outbox"]) == len(outbox), "Duplicate outbox IDs")
    for row in document["side_outbox"]:
        check(
            row["sha"] == digest(row["body"].encode()) and row["study"] == identifier,
            "Outbox binding differs",
        )
    check(
        document["publication"]
        == {
            "planned": len(plan),
            "acknowledged": sum(row["ack_offset"] is not None for row in document["deliveries"]),
        },
        "Publication progress differs",
    )
    check(
        document["late_output"]
        == {
            "planned": len(outbox),
            "acknowledged": sum(row["ack_offset"] is not None for row in document["side_outbox"]),
        },
        "Late output progress differs",
    )
    if study["state"] == "completed":
        check(
            all(p["captured_high"] == p["next_offset"] for p in document["partitions"]),
            "Completed study did not exhaust captured physical offsets",
        )
        check(
            all(closed) and len(seen_events) == len(records),
            "Completed study omits source observations",
        )
        check(
            document["late_output"]["acknowledged"] == len(outbox),
            "Completed study has unacknowledged side effects",
        )
        by_offset = {(r["partition"], r["offset"]): r for r in document["receipts"]}
        for delivery in document["deliveries"]:
            receipt = by_offset.get((delivery["partition"], delivery["ack_offset"]))
            check(
                receipt is not None
                and receipt["delivery"] == delivery["seq"]
                and receipt["body_sha"] == delivery["sha"],
                "Publication ACK offset does not identify its input record",
            )
    side_count = None
    if side is not None:
        check(side["topic"] == study["topic"] + "-late", "Wrong side topic")
        check(
            side["cluster_id"] == study["cluster_id"]
            and side["topic_id"] == study["late_topic_id"],
            "Late-topic identity binding differs",
        )
        check(
            side["captured_high_offset"] == len(side["records"]), "Late-topic high offset mismatch"
        )
        ids = Counter()
        for offset, row in enumerate(side["records"]):
            check(row["offset"] == offset and row["key"] in outbox, "Unexpected late-topic record")
            check(row["body"] == outbox[row["key"]], "Late Kafka body differs from atomic outbox")
            ids[row["key"]] += 1
        check(set(ids) == set(outbox), "Late topic omitted outbox IDs")
        for row in document["side_outbox"]:
            check(
                row["ack_offset"] is not None
                and side["records"][row["ack_offset"]]["key"] == row["id"],
                "Outbox ACK offset does not identify its Kafka record",
            )
        side_count = {
            "records": len(side["records"]),
            "unique_effect_ids": len(ids),
            "duplicate_deliveries": sum(ids.values()) - len(ids),
        }
    return {
        "schema": 1,
        "study": identifier,
        "state": study["state"],
        "source_records": len(records),
        "missing_utc_hours": [datetime.fromtimestamp(t, timezone.utc).isoformat() for t in missing],
        "receipts": len(document["receipts"]),
        "unique_observations": len(seen_events),
        "window_aggregates": len(windows),
        "counts": dict(counts),
        "offsets": offsets,
        "late_kafka": side_count,
        "current_source_checked": check_current,
        "scope": "Independent original-page decoding, authored plan reconstruction, receipt-order state reduction and exact aggregate/checkpoint/outbox comparison. Kafka side records, when supplied, are readback evidence; this verifier does not contact the broker.",
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("study", type=Path)
    parser.add_argument("--side", type=Path)
    parser.add_argument("--report", type=Path)
    parser.add_argument(
        "--historical-source",
        action="store_true",
        help="Do not assert current working files match a historical export",
    )
    args = parser.parse_args()
    report = verify(
        read(args.study),
        side=read(args.side) if args.side else None,
        check_current=not args.historical_source,
    )
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
