"""Closed, bounded wire contracts; no permissive JSON coercions."""

import hashlib
import json
import math
import re


class Conflict(ValueError):
    pass


def exact(value, fields):
    if not isinstance(value, dict) or set(value) != set(fields):
        raise ValueError("Expected exactly: " + ", ".join(fields))
    return value


def integer(value, name, low=0, high=2**53 - 1):
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{name} must be an integer in [{low}, {high}]")
    return value


def key(value, name="Key"):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}", value):
        raise ValueError(f"{name} must be 1–80 ASCII identifier characters")
    return value


def canonical(value):
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    )


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def strict_json(raw):
    def pairs(items):
        result = {}
        for k, v in items:
            if k in result:
                raise ValueError("Duplicate JSON key")
            result[k] = v
        return result

    def reject(value):
        raise ValueError("Non-finite JSON number")

    def finite(value):
        number = float(value)
        if not math.isfinite(number):
            reject(value)
        return number

    def walk(value, depth=0):
        if depth > 16:
            raise ValueError("JSON nesting exceeds 16 levels")
        if isinstance(value, str) and any(0xD800 <= ord(c) <= 0xDFFF for c in value):
            raise ValueError("Unpaired Unicode surrogate")
        if isinstance(value, dict):
            for k, v in value.items():
                walk(k, depth + 1)
                walk(v, depth + 1)
        elif isinstance(value, list):
            for v in value:
                walk(v, depth + 1)

    try:
        result = json.loads(raw, object_pairs_hook=pairs, parse_constant=reject, parse_float=finite)
        walk(result)
        return result
    except (UnicodeError, RecursionError) as error:
        raise ValueError("Invalid or excessively nested JSON") from error


def settings(value):
    exact(value, ["name", "scenario", "window_hours", "lateness_hours", "disorder_hours"])
    name = value["name"]
    if (
        not isinstance(name, str)
        or not 1 <= len(name.strip()) <= 64
        or any(ord(c) < 32 for c in name)
    ):
        raise ValueError("Study name must contain 1–64 printable characters")
    if value["scenario"] not in ("ordered", "delayed", "stress"):
        raise ValueError("Unknown replay scenario")
    if type(value["window_hours"]) is not int or value["window_hours"] not in (
        3,
        6,
        12,
        24,
    ):
        raise ValueError("Window width must be 3, 6, 12 or 24 hours")
    integer(value["lateness_hours"], "Allowed lateness", 0, 24)
    integer(value["disorder_hours"], "Partition watermark delay", 0, 12)
    return {**value, "name": name.strip()}
