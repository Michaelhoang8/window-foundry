"""A study never silently resumes with changed processing semantics."""

import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FILES = [
    "foundry/contract.py",
    "foundry/source.py",
    "foundry/store.py",
    "foundry/kafka.py",
    "foundry/runtime.py",
    "foundry/worker.py",
    "foundry/identity.py",
]


def inventory():
    return {name: hashlib.sha256((ROOT / name).read_bytes()).hexdigest() for name in FILES}


LOADED = inventory()
IDENTITY = hashlib.sha256(
    json.dumps(LOADED, sort_keys=True, separators=(",", ":")).encode()
).hexdigest()


def check_loaded():
    if inventory() != LOADED:
        raise ValueError(
            "Processing source changed after process startup; restart with a new study workspace"
        )
