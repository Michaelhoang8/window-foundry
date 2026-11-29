"""Verify immutable publisher bytes and normalize explicit UTC observation fields."""

import gzip
import json
from collections import Counter
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from .contract import canonical, sha

ROOT = Path(__file__).resolve().parents[1]
START = int(datetime(2024, 1, 1, tzinfo=UTC).timestamp())
END = int(datetime(2025, 1, 1, tzinfo=UTC).timestamp())


def tenths(value):
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        raise ValueError("Temperature must be a number or null")
    number = Decimal(str(value))
    if not number.is_finite() or not -100 <= number <= 100:
        raise ValueError("Temperature outside the retained profile")
    sign, digits, exponent = number.as_tuple()
    coefficient = int("".join(map(str, digits)) or "0") * (-1 if sign else 1)
    shift = exponent + 1
    if coefficient == 0:
        return 0
    if shift >= 0:
        return coefficient * 10**shift
    if -shift > len(digits):
        raise ValueError("Unexpected fractional temperature precision")
    divisor = 10 ** (-shift)
    if coefficient % divisor:
        raise ValueError("Unexpected fractional temperature precision")
    return coefficient // divisor


def normalize(feature):
    p = feature["properties"]
    stamp = datetime.strptime(p["UTC_DATE"], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC)
    timestamp = int(stamp.timestamp())
    if not START <= timestamp < END or stamp.minute or stamp.second:
        raise ValueError("Observation outside hourly 2024 UTC selection")
    for field, actual in [
        ("UTC_YEAR", stamp.year),
        ("UTC_MONTH", stamp.month),
        ("UTC_DAY", stamp.day),
    ]:
        if type(p[field]) is not int or p[field] != actual:
            raise ValueError("UTC date and component fields disagree")
    if p["CLIMATE_IDENTIFIER"] != "3031094" or feature["id"] != p["ID"]:
        raise ValueError("Source identity mismatch")
    flag = p["TEMP_FLAG"]
    if flag is not None and (not isinstance(flag, str) or len(flag) > 16):
        raise ValueError("Unexpected source temperature flag")
    return {
        "id": feature["id"],
        "station": "3031094",
        "utc": p["UTC_DATE"],
        "time": timestamp,
        "local": p["LOCAL_DATE"],
        "temperature": tenths(p["TEMP"]),
        "flag": flag,
        "feature_sha256": sha(canonical(feature).encode()),
    }


def decode_page(raw):
    # Validate the publisher's numeric lexeme before binary64 JSON decoding can
    # erase a fractional tail. Other original fields remain in the raw snapshot.
    precise = json.loads(raw, parse_float=Decimal)
    for feature in precise["features"]:
        tenths(feature["properties"]["TEMP"])
    return json.loads(raw)


class Catalog:
    def __init__(self, folder=None):
        self.folder = Path(folder or ROOT / "sources/eccc")
        raw_manifest = (self.folder / "manifest.json").read_bytes()
        self.sha = sha(raw_manifest)
        self.manifest = json.loads(raw_manifest)
        self.records = {}
        self.features = {}
        stamps = []
        previous = None
        expected_offset = 0
        for page in self.manifest["pages"]:
            if page["offset"] != expected_offset or Path(page["file"]).name != page["file"]:
                raise ValueError("Invalid source page inventory")
            packed = (self.folder / page["file"]).read_bytes()
            if sha(packed) != page["sha256"] or len(packed) != page["bytes"]:
                raise ValueError("Publisher page bytes changed")
            raw = gzip.decompress(packed)
            if sha(raw) != page["raw_sha256"]:
                raise ValueError("Publisher response bytes changed")
            payload = decode_page(raw)
            rows = payload["features"]
            if (
                len(rows) != page["rows"]
                or len(rows) != payload["numberReturned"]
                or payload["numberMatched"] != self.manifest["rows"]
            ):
                raise ValueError("Publisher page counts disagree")
            for feature in rows:
                item = normalize(feature)
                if item["id"] in self.records or (
                    previous is not None and item["time"] <= previous
                ):
                    raise ValueError("Duplicate or unordered source observations")
                previous = item["time"]
                stamps.append(item["time"])
                self.records[item["id"]] = item
                self.features[item["id"]] = feature
            expected_offset += len(rows)
        if expected_offset != self.manifest["rows"]:
            raise ValueError("Incomplete publisher page inventory")
        for item in self.manifest["metadata"]:
            if Path(item["file"]).name != item["file"]:
                raise ValueError("Invalid source metadata path")
            raw = (self.folder / item["file"]).read_bytes()
            if len(raw) != item["bytes"] or sha(raw) != item["sha256"]:
                raise ValueError("Source metadata changed")
        hours = set(stamps)
        missing = [
            datetime.fromtimestamp(t, UTC).isoformat()
            for t in range(START, END, 3600)
            if t not in hours
        ]
        station = json.loads((self.folder / "station.json").read_bytes())
        self.quality = {
            "source_sha256": self.sha,
            "records": len(stamps),
            "expected_hourly_slots": (END - START) // 3600,
            "missing_hours": missing,
            "duplicate_hours": 0,
            "null_temperature": sum(x["temperature"] is None for x in self.records.values()),
            "temperature_flags": dict(
                Counter(x["flag"] or "unflagged" for x in self.records.values())
            ),
            "station_metadata": [x["properties"] for x in station["features"]],
            "utc_field_interpretation": "UTC_DATE is interpreted as UTC by its explicit publisher field name. It omits Z; generic datetime selects LOCAL_DATE instead.",
            "source_time_contract": "Historical local record times are local standard time. No daylight-saving conversion is applied.",
            "snapshot_limit": "The API provides no demonstrated atomic snapshot token. Counts, ordered unique IDs and hashes describe this retained acquisition.",
        }


def plan(catalog, study_id, config):
    """Authored delivery schedule, never an observed publisher latency series."""
    deliveries = []
    for index, observation in enumerate(catalog.records.values()):
        delay = 0
        if config["scenario"] != "ordered":
            delay = 18 * 3600 if index % 37 == 9 else 8 * 3600 if index % 11 == 4 else 0
        delivery_time = observation["time"] + delay
        partition = int(sha(observation["id"].encode())[:8], 16) % 2
        deliveries.append((delivery_time, index * 2, partition, observation, "observation"))
        if config["scenario"] == "stress" and index % 41 == 5:
            deliveries.append(
                (
                    delivery_time + 3600,
                    index * 2 + 1,
                    partition,
                    observation,
                    "duplicate-fixture",
                )
            )
    deliveries.sort(key=lambda x: (x[0], x[1]))
    result = []
    for position, (arrival, _, partition, observation, label) in enumerate(deliveries):
        seq = position + 1
        envelope = {
            "schema": 1,
            "study": study_id,
            "delivery": seq,
            "kind": "observation",
            "source_sha256": catalog.sha,
            "observation": observation,
        }
        result.append(
            {
                "seq": seq,
                "partition": partition,
                "arrival": arrival,
                "label": label,
                "body": canonical(envelope),
            }
        )
    if config["scenario"] == "stress":
        # These three records are intentionally invalid transport fixtures.
        # They never alter a publisher observation's values.
        for index, bad in enumerate(['{"schema":1,"schema":2}', "null", '{"temperature":"NaN"}']):
            result.insert(
                30 + index * 40,
                {
                    "seq": 0,
                    "partition": index % 2,
                    "arrival": START + 36 * 3600,
                    "label": "malformed-fixture",
                    "body": bad,
                },
            )
        # Rebind delivery IDs to the final immutable publication order.
        for seq, item in enumerate(result, 1):
            item["seq"] = seq
            if item["label"] != "malformed-fixture":
                envelope = json.loads(item["body"])
                envelope["delivery"] = seq
                item["body"] = canonical(envelope)
    for partition in range(2):
        seq = len(result) + 1
        envelope = {
            "schema": 1,
            "study": study_id,
            "delivery": seq,
            "kind": "end",
            "source_sha256": catalog.sha,
            "partition": partition,
        }
        result.append(
            {
                "seq": seq,
                "partition": partition,
                "arrival": END + 24 * 3600,
                "label": "finite-replay-end",
                "body": canonical(envelope),
            }
        )
    return result
