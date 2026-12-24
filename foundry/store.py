"""Atomic inbox, offset checkpoint, event-time windows and late-output outbox."""

import json
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

from .contract import (
    Conflict,
    canonical,
    exact,
    integer,
    key,
    settings,
    sha,
    strict_json,
)
from .identity import IDENTITY, LOADED, check_loaded
from .source import END, START, plan


def now():
    return datetime.now(UTC).isoformat()


class Store:
    def __init__(self, path, catalog, checkpoint=None):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.catalog = catalog
        self.checkpoint = checkpoint
        with self.connect() as db:
            db.executescript("""
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS studies(
                    id TEXT PRIMARY KEY, request_key TEXT UNIQUE NOT NULL, config TEXT NOT NULL,
                    source_sha TEXT NOT NULL, implementation_sha TEXT NOT NULL, topic TEXT UNIQUE NOT NULL, topic_id TEXT, late_topic_id TEXT,
                    cluster_id TEXT, created TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'created',
                    watermark INTEGER NOT NULL, token TEXT, error TEXT,
                    revision INTEGER NOT NULL DEFAULT 0);
                CREATE TABLE IF NOT EXISTS deliveries(
                    study TEXT NOT NULL REFERENCES studies(id), seq INTEGER NOT NULL,
                    partition INTEGER NOT NULL, arrival INTEGER NOT NULL, label TEXT NOT NULL,
                    body TEXT NOT NULL, sha TEXT NOT NULL, ack_offset INTEGER, ack_at TEXT,
                    PRIMARY KEY(study,seq));
                CREATE TABLE IF NOT EXISTS partitions(
                    study TEXT NOT NULL REFERENCES studies(id), partition INTEGER NOT NULL,
                    next_offset INTEGER NOT NULL DEFAULT 0, max_event INTEGER,
                    closed INTEGER NOT NULL DEFAULT 0, broker_commit INTEGER, captured_high INTEGER,
                    PRIMARY KEY(study,partition));
                CREATE TABLE IF NOT EXISTS receipts(
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT, study TEXT NOT NULL REFERENCES studies(id),
                    partition INTEGER NOT NULL, offset INTEGER NOT NULL, delivery INTEGER,
                    body_sha TEXT NOT NULL, key_hex TEXT NOT NULL, disposition TEXT NOT NULL,
                    source_id TEXT, event_time INTEGER, temperature INTEGER, watermark INTEGER NOT NULL,
                    after_watermark INTEGER NOT NULL, reason TEXT, created TEXT NOT NULL,
                    UNIQUE(study,partition,offset));
                CREATE TABLE IF NOT EXISTS seen_deliveries(
                    study TEXT NOT NULL, delivery INTEGER NOT NULL, receipt INTEGER NOT NULL,
                    PRIMARY KEY(study,delivery), FOREIGN KEY(study,delivery) REFERENCES deliveries(study,seq));
                CREATE TABLE IF NOT EXISTS observations(
                    study TEXT NOT NULL REFERENCES studies(id), source_id TEXT NOT NULL,
                    receipt INTEGER NOT NULL, event_time INTEGER NOT NULL, temperature INTEGER,
                    flag TEXT, start INTEGER NOT NULL, disposition TEXT NOT NULL, watermark INTEGER NOT NULL,
                    PRIMARY KEY(study,source_id));
                CREATE TABLE IF NOT EXISTS windows(
                    study TEXT NOT NULL REFERENCES studies(id), start INTEGER NOT NULL,
                    count INTEGER NOT NULL, valid INTEGER NOT NULL, total INTEGER NOT NULL,
                    minimum INTEGER, maximum INTEGER, late INTEGER NOT NULL, flagged INTEGER NOT NULL,
                    PRIMARY KEY(study,start));
                CREATE TABLE IF NOT EXISTS side_outbox(
                    study TEXT NOT NULL REFERENCES studies(id), id TEXT NOT NULL,
                    body TEXT NOT NULL, sha TEXT NOT NULL, ack_offset INTEGER, ack_at TEXT,
                    PRIMARY KEY(study,id));
                CREATE TABLE IF NOT EXISTS actions(
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT, study TEXT NOT NULL REFERENCES studies(id),
                    at TEXT NOT NULL, action TEXT NOT NULL, detail TEXT NOT NULL);
            """)

    @contextmanager
    def connect(self, write=False):
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA synchronous=FULL")
        try:
            if write:
                db.execute("BEGIN IMMEDIATE")
            yield db
            if write:
                db.commit()
        except BaseException:
            if write:
                db.rollback()
            raise
        finally:
            db.close()

    def _study(self, db, study):
        row = db.execute("SELECT * FROM studies WHERE id=?", (study,)).fetchone()
        if row is None:
            raise KeyError("Study not found")
        if row["source_sha"] != self.catalog.sha:
            raise Conflict("Study is bound to a different source snapshot")
        if row["implementation_sha"] != IDENTITY:
            raise Conflict(
                "Study is bound to different processing source; use its original source or create a new workspace"
            )
        return dict(row)

    def _lease(self, db, study, token):
        row = self._study(db, study)
        if row["token"] != token or token is None:
            raise Conflict("Worker generation is no longer active")
        return row

    def _action(self, db, study, action, detail):
        db.execute(
            "INSERT INTO actions(study,at,action,detail) VALUES(?,?,?,?)",
            (study, now(), action, canonical(detail)),
        )

    def create(self, request_key, config):
        check_loaded()
        key(request_key, "Request key")
        config = settings(config)
        encoded = canonical(config)
        study = uuid.uuid4().hex
        planned = plan(self.catalog, study, config)
        with self.connect(True) as db:
            prior = db.execute(
                "SELECT * FROM studies WHERE request_key=?", (request_key,)
            ).fetchone()
            if prior:
                if (
                    prior["config"] != encoded
                    or prior["source_sha"] != self.catalog.sha
                    or prior["implementation_sha"] != IDENTITY
                ):
                    raise Conflict("Request key already belongs to another study configuration")
                return dict(prior)
            if db.execute("SELECT count(*) FROM studies").fetchone()[0] >= 24:
                raise ValueError("This local workspace is limited to 24 retained studies")
            db.execute(
                "INSERT INTO studies(id,request_key,config,source_sha,implementation_sha,topic,created,watermark) VALUES(?,?,?,?,?,?,?,?)",
                (
                    study,
                    request_key,
                    encoded,
                    self.catalog.sha,
                    IDENTITY,
                    "wf-" + study,
                    now(),
                    START,
                ),
            )
            db.executemany(
                "INSERT INTO deliveries(study,seq,partition,arrival,label,body,sha) VALUES(?,?,?,?,?,?,?)",
                [
                    (
                        study,
                        x["seq"],
                        x["partition"],
                        x["arrival"],
                        x["label"],
                        x["body"],
                        sha(x["body"].encode()),
                    )
                    for x in planned
                ],
            )
            db.executemany(
                "INSERT INTO partitions(study,partition) VALUES(?,?)",
                [(study, 0), (study, 1)],
            )
            self._action(
                db,
                study,
                "created",
                {"deliveries": len(planned), "scenario": config["scenario"]},
            )
            return self._study(db, study)

    def list(self):
        with self.connect() as db:
            return [dict(r) for r in db.execute("SELECT * FROM studies ORDER BY created DESC")]

    def recover(self):
        with self.connect(True) as db:
            for row in db.execute(
                "SELECT id,state FROM studies WHERE token IS NOT NULL"
            ).fetchall():
                self._action(db, row["id"], "interrupted", {"previous_state": row["state"]})
            db.execute(
                "UPDATE studies SET token=NULL,state='interrupted',error='Controller restarted; resume from committed offsets.',revision=revision+1 WHERE token IS NOT NULL"
            )

    def begin(self, study, mode):
        check_loaded()
        if mode not in ("produce", "consume", "relay"):
            raise ValueError("Unknown worker mode")
        token = uuid.uuid4().hex
        with self.connect(True) as db:
            row = self._study(db, study)
            if row["token"]:
                raise Conflict("A worker already owns this study")
            if mode != "produce" and (
                not row["topic_id"]
                or db.execute(
                    "SELECT count(*) FROM deliveries WHERE study=? AND ack_offset IS NULL",
                    (study,),
                ).fetchone()[0]
            ):
                raise Conflict("Publish every replay record before consuming or relaying")
            state = {
                "produce": "publishing",
                "consume": "consuming",
                "relay": "relaying",
            }[mode]
            db.execute(
                "UPDATE studies SET token=?,state=?,error=NULL,revision=revision+1 WHERE id=?",
                (token, state, study),
            )
            self._action(db, study, "worker-start", {"mode": mode, "token": token})
        return token

    def finish(self, study, token, state, error=None):
        with self.connect(True) as db:
            self._lease(db, study, token)
            if state == "completed":
                partitions = db.execute(
                    "SELECT * FROM partitions WHERE study=?", (study,)
                ).fetchall()
                pending_inputs = db.execute(
                    "SELECT count(*) FROM deliveries WHERE study=? AND ack_offset IS NULL", (study,)
                ).fetchone()[0]
                pending_outputs = db.execute(
                    "SELECT count(*) FROM side_outbox WHERE study=? AND ack_offset IS NULL",
                    (study,),
                ).fetchone()[0]
                if (
                    pending_inputs
                    or pending_outputs
                    or len(partitions) != 2
                    or not all(
                        p["closed"]
                        and p["captured_high"] is not None
                        and p["next_offset"] == p["captured_high"]
                        for p in partitions
                    )
                ):
                    raise Conflict(
                        "Completion requires validated ends, exhausted captured input and acknowledged outputs"
                    )
            db.execute(
                "UPDATE studies SET token=NULL,state=?,error=?,revision=revision+1 WHERE id=?",
                (state, error, study),
            )
            self._action(db, study, "worker-finish", {"state": state, "error": error})

    def pause(self, study):
        with self.connect(True) as db:
            row = self._study(db, study)
            if row["token"]:
                db.execute(
                    "UPDATE studies SET token=NULL,state='paused',revision=revision+1 WHERE id=?",
                    (study,),
                )
                self._action(db, study, "paused", {"previous_state": row["state"]})

    def bind(self, study, token, cluster, topic_id, late_id):
        with self.connect(True) as db:
            row = self._lease(db, study, token)
            if row["topic_id"] and (
                row["topic_id"],
                row["late_topic_id"],
                row["cluster_id"],
            ) != (topic_id, late_id, cluster):
                raise Conflict("Broker cluster/topic identity changed; offset reuse is unsafe")
            db.execute(
                "UPDATE studies SET cluster_id=?,topic_id=?,late_topic_id=? WHERE id=?",
                (cluster, topic_id, late_id, study),
            )

    def pending(self, study, limit=100):
        with self.connect() as db:
            self._study(db, study)
            return [
                dict(r)
                for r in db.execute(
                    "SELECT * FROM deliveries WHERE study=? AND ack_offset IS NULL ORDER BY seq LIMIT ?",
                    (study, limit),
                )
            ]

    def acknowledge(self, study, token, seq, partition, offset):
        with self.connect(True) as db:
            self._lease(db, study, token)
            row = db.execute(
                "SELECT partition FROM deliveries WHERE study=? AND seq=?", (study, seq)
            ).fetchone()
            if row is None or row["partition"] != partition:
                raise Conflict("Acknowledgement did not match publication")
            db.execute(
                "UPDATE deliveries SET ack_offset=coalesce(ack_offset,?),ack_at=coalesce(ack_at,?) WHERE study=? AND seq=?",
                (offset, now(), study, seq),
            )

    def progress(self, study):
        with self.connect() as db:
            return self._study(db, study), [
                dict(r)
                for r in db.execute(
                    "SELECT * FROM partitions WHERE study=? ORDER BY partition",
                    (study,),
                )
            ]

    def checkpoint_broker(self, study, token, partition, offset):
        with self.connect(True) as db:
            self._lease(db, study, token)
            row = db.execute(
                "SELECT next_offset FROM partitions WHERE study=? AND partition=?",
                (study, partition),
            ).fetchone()
            if offset > row[0]:
                raise Conflict("Broker commit cannot precede the local checkpoint")
            db.execute(
                "UPDATE partitions SET broker_commit=? WHERE study=? AND partition=?",
                (offset, study, partition),
            )

    def capture(self, study, token, bounds):
        with self.connect(True) as db:
            self._lease(db, study, token)
            if set(bounds) != {0, 1}:
                raise ValueError("Capture must include exactly two partitions")
            for partition, (low, high) in bounds.items():
                integer(low, "Low offset")
                integer(high, "High offset")
                current = db.execute(
                    "SELECT next_offset FROM partitions WHERE study=? AND partition=?",
                    (study, partition),
                ).fetchone()[0]
                last_ack = db.execute(
                    "SELECT max(ack_offset) FROM deliveries WHERE study=? AND partition=?",
                    (study, partition),
                ).fetchone()[0]
                if not low <= current <= high or last_ack is None or high <= last_ack:
                    raise Conflict(
                        "Broker offsets no longer contain every acknowledged replay record"
                    )
                db.execute(
                    "UPDATE partitions SET captured_high=? WHERE study=? AND partition=?",
                    (high, study, partition),
                )
            self._action(
                db, study, "input-high-offset-capture", {str(k): list(v) for k, v in bounds.items()}
            )

    def apply(self, study, token, partition, offset, raw_key, raw_body):
        integer(partition, "Partition", 0, 1)
        integer(offset, "Offset")
        if not isinstance(raw_key, bytes) or not isinstance(raw_body, bytes):
            raise ValueError("Broker key and body must be bytes")
        if len(raw_key) > 80 or len(raw_body) > 8192:
            raise ValueError("Broker record exceeds configured wire bound")
        digest = sha(raw_body)
        with self.connect(True) as db:
            row = self._lease(db, study, token)
            current = db.execute(
                "SELECT * FROM partitions WHERE study=? AND partition=?",
                (study, partition),
            ).fetchone()
            if offset < current["next_offset"]:
                prior = db.execute(
                    "SELECT body_sha,key_hex FROM receipts WHERE study=? AND partition=? AND offset=?",
                    (study, partition, offset),
                ).fetchone()
                if not prior or (prior["body_sha"], prior["key_hex"]) != (
                    digest,
                    raw_key.hex(),
                ):
                    raise Conflict("Checkpointed offset no longer contains the original bytes")
                return {
                    "disposition": "checkpointed-replay",
                    "watermark": row["watermark"],
                }
            if offset != current["next_offset"]:
                raise Conflict("Kafka offset gap: retention or an unexpected topic mutation")
            config = json.loads(row["config"])
            width = config["window_hours"] * 3600
            lateness = config["lateness_hours"] * 3600
            watermark = row["watermark"]
            decision, reason, observation, delivery = "quarantine", None, None, None
            mark_seen = False
            try:
                text = raw_key.decode("ascii")
                if not text.isdigit() or str(int(text)) != text:
                    raise ValueError("Delivery key must be a canonical positive integer")
                delivery = integer(int(text), "Delivery", 1, 20000)
                planned = db.execute(
                    "SELECT * FROM deliveries WHERE study=? AND seq=?",
                    (study, delivery),
                ).fetchone()
                if not planned or planned["partition"] != partition or planned["sha"] != digest:
                    raise ValueError("Record does not match the immutable replay plan")
                if db.execute(
                    "SELECT 1 FROM seen_deliveries WHERE study=? AND delivery=?",
                    (study, delivery),
                ).fetchone():
                    decision = "duplicate-delivery"
                else:
                    mark_seen = True
                    item = strict_json(raw_body)
                    if not isinstance(item, dict):
                        raise ValueError("Envelope must be an object")
                    if item.get("kind") == "end":
                        exact(
                            item,
                            [
                                "schema",
                                "study",
                                "delivery",
                                "kind",
                                "source_sha256",
                                "partition",
                            ],
                        )
                    else:
                        exact(
                            item,
                            [
                                "schema",
                                "study",
                                "delivery",
                                "kind",
                                "source_sha256",
                                "observation",
                            ],
                        )
                    if (
                        type(item["schema"]) is not int
                        or item["schema"] != 1
                        or item["study"] != study
                        or item["delivery"] != delivery
                        or item["source_sha256"] != self.catalog.sha
                    ):
                        raise ValueError("Envelope identity mismatch")
                    if current["closed"]:
                        raise ValueError("New record arrived after this finite partition ended")
                    if item["kind"] == "end":
                        if type(item["partition"]) is not int or item["partition"] != partition:
                            raise ValueError("End marker partition mismatch")
                        remaining = db.execute(
                            """SELECT count(*) FROM deliveries d LEFT JOIN seen_deliveries s
                            ON d.study=s.study AND d.seq=s.delivery WHERE d.study=? AND d.partition=?
                            AND d.seq<>? AND s.delivery IS NULL""",
                            (study, partition, delivery),
                        ).fetchone()[0]
                        if remaining:
                            raise ValueError("End marker preceded planned deliveries")
                        decision = "end"
                        db.execute(
                            "UPDATE partitions SET closed=1 WHERE study=? AND partition=?",
                            (study, partition),
                        )
                    elif item["kind"] == "observation":
                        value = item["observation"]
                        if not isinstance(value, dict) or not isinstance(value.get("id"), str):
                            raise ValueError("Missing observation identity")
                        original = self.catalog.records.get(value["id"])
                        if original is None or canonical(original) != canonical(value):
                            raise ValueError(
                                "Observation differs from its retained publisher record"
                            )
                        observation = original
                        prior = db.execute(
                            "SELECT 1 FROM observations WHERE study=? AND source_id=?",
                            (study, value["id"]),
                        ).fetchone()
                        if prior:
                            decision = "duplicate-event"
                        else:
                            start = value["time"] // width * width
                            decision = (
                                "expired"
                                if watermark >= start + width + lateness
                                else "late"
                                if value["time"] < watermark
                                else "on-time"
                            )
                            db.execute(
                                "UPDATE partitions SET max_event=max(coalesce(max_event,?),?) WHERE study=? AND partition=?",
                                (value["time"], value["time"], study, partition),
                            )
                    else:
                        raise ValueError("Unknown record kind")
            except (ValueError, UnicodeError) as error:
                decision, reason, observation = "quarantine", str(error), None
            final_watermark = END + width + lateness
            clocks = [
                final_watermark
                if p["closed"]
                else max(START, p["max_event"] - config["disorder_hours"] * 3600)
                if p["max_event"] is not None
                else START
                for p in db.execute(
                    "SELECT * FROM partitions WHERE study=? ORDER BY partition",
                    (study,),
                )
            ]
            after = max(watermark, min(clocks))
            cursor = db.execute(
                """INSERT INTO receipts(study,partition,offset,delivery,body_sha,key_hex,disposition,
                source_id,event_time,temperature,watermark,after_watermark,reason,created) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    study,
                    partition,
                    offset,
                    delivery,
                    digest,
                    raw_key.hex(),
                    decision,
                    observation["id"] if observation else None,
                    observation["time"] if observation else None,
                    observation["temperature"] if observation else None,
                    watermark,
                    after,
                    reason,
                    now(),
                ),
            )
            receipt = cursor.lastrowid
            if mark_seen:
                db.execute(
                    "INSERT INTO seen_deliveries VALUES(?,?,?)",
                    (study, delivery, receipt),
                )
            if observation and decision in {"on-time", "late", "expired"}:
                value = observation["temperature"]
                start = observation["time"] // width * width
                db.execute(
                    "INSERT INTO observations VALUES(?,?,?,?,?,?,?,?,?)",
                    (
                        study,
                        observation["id"],
                        receipt,
                        observation["time"],
                        value,
                        observation["flag"],
                        start,
                        decision,
                        watermark,
                    ),
                )
                if decision != "expired":
                    db.execute(
                        """INSERT INTO windows VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(study,start) DO UPDATE SET
                        count=count+1,valid=valid+excluded.valid,total=total+excluded.total,
                        minimum=CASE WHEN excluded.minimum IS NULL THEN minimum WHEN minimum IS NULL THEN excluded.minimum ELSE min(minimum,excluded.minimum) END,
                        maximum=CASE WHEN excluded.maximum IS NULL THEN maximum WHEN maximum IS NULL THEN excluded.maximum ELSE max(maximum,excluded.maximum) END,
                        late=late+excluded.late,flagged=flagged+excluded.flagged""",
                        (
                            study,
                            start,
                            1,
                            int(value is not None),
                            value or 0,
                            value,
                            value,
                            int(decision == "late"),
                            int(observation["flag"] is not None),
                        ),
                    )
                if decision in {"late", "expired"}:
                    body = canonical(
                        {
                            "schema": 1,
                            "id": observation["id"],
                            "study": study,
                            "disposition": decision,
                            "observation": observation,
                            "arrival_watermark": watermark,
                            "input_partition": partition,
                            "input_offset": offset,
                        }
                    )
                    db.execute(
                        "INSERT INTO side_outbox(study,id,body,sha) VALUES(?,?,?,?)",
                        (study, observation["id"], body, sha(body.encode())),
                    )
            db.execute(
                "UPDATE partitions SET next_offset=? WHERE study=? AND partition=?",
                (offset + 1, study, partition),
            )
            db.execute(
                "UPDATE studies SET watermark=?,revision=revision+1 WHERE id=?",
                (after, study),
            )
            if self.checkpoint:
                self.checkpoint(
                    "before-input-commit",
                    {"study": study, "partition": partition, "offset": offset, "receipt": receipt},
                )
            return {
                "sequence": receipt,
                "disposition": decision,
                "watermark": watermark,
                "after_watermark": after,
            }

    def side_pending(self, study, limit=100):
        with self.connect() as db:
            return [
                dict(r)
                for r in db.execute(
                    "SELECT * FROM side_outbox WHERE study=? AND ack_offset IS NULL ORDER BY id LIMIT ?",
                    (study, limit),
                )
            ]

    def side_ack(self, study, token, identifier, offset):
        with self.connect(True) as db:
            self._lease(db, study, token)
            db.execute(
                "UPDATE side_outbox SET ack_offset=coalesce(ack_offset,?),ack_at=coalesce(ack_at,?) WHERE study=? AND id=?",
                (offset, now(), study, identifier),
            )

    def snapshot(self, study, full=False):
        with self.connect() as db:
            db.execute("BEGIN")
            row = self._study(db, study)
            config = json.loads(row["config"])
            row["config"] = config
            row.pop("token")
            data = {
                "schema": 1,
                "implementation": LOADED,
                "study": row,
                "partitions": [
                    dict(r)
                    for r in db.execute(
                        "SELECT * FROM partitions WHERE study=? ORDER BY partition",
                        (study,),
                    )
                ],
                "counts": dict(
                    db.execute(
                        "SELECT disposition,count(*) FROM receipts WHERE study=? GROUP BY disposition",
                        (study,),
                    ).fetchall()
                ),
                "publication": dict(
                    db.execute(
                        "SELECT count(*) AS planned,count(ack_offset) AS acknowledged FROM deliveries WHERE study=?",
                        (study,),
                    ).fetchone()
                ),
                "late_output": dict(
                    db.execute(
                        "SELECT count(*) AS planned,count(ack_offset) AS acknowledged FROM side_outbox WHERE study=?",
                        (study,),
                    ).fetchone()
                ),
                "windows": [
                    dict(r)
                    for r in db.execute(
                        "SELECT * FROM windows WHERE study=? ORDER BY start", (study,)
                    )
                ],
                "observations": [
                    dict(r)
                    for r in db.execute(
                        "SELECT * FROM observations WHERE study=? ORDER BY event_time",
                        (study,),
                    )
                ],
                "receipts": [
                    dict(r)
                    for r in db.execute(
                        "SELECT * FROM receipts WHERE study=? ORDER BY sequence "
                        + ("" if full else "DESC LIMIT 100"),
                        (study,),
                    )
                ],
                "actions": [
                    dict(r)
                    for r in db.execute(
                        "SELECT * FROM actions WHERE study=? ORDER BY sequence",
                        (study,),
                    )
                ],
                "quarantine": [
                    dict(r)
                    for r in db.execute(
                        "SELECT * FROM receipts WHERE study=? AND disposition='quarantine' ORDER BY sequence",
                        (study,),
                    )
                ],
            }
            if full:
                data["deliveries"] = [
                    dict(r)
                    for r in db.execute(
                        "SELECT * FROM deliveries WHERE study=? ORDER BY seq", (study,)
                    )
                ]
                data["side_outbox"] = [
                    dict(r)
                    for r in db.execute(
                        "SELECT * FROM side_outbox WHERE study=? ORDER BY id", (study,)
                    )
                ]
            for window in data["windows"]:
                window["end"] = window["start"] + config["window_hours"] * 3600
                window["final_at"] = window["end"] + config["lateness_hours"] * 3600
                window["state"] = (
                    "final"
                    if row["watermark"] >= window["final_at"]
                    else "grace"
                    if row["watermark"] >= window["end"]
                    else "open"
                )
            return data
