"""Real Kafka protocol clients. SQLite checkpoints are authoritative on restart."""

import time

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Producer,
    TopicCollection,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient, NewTopic

from .contract import Conflict

BOOTSTRAP = "127.0.0.1:19110"


def base(bootstrap):
    if bootstrap != BOOTSTRAP:
        raise ValueError("This study connects only to its documented loopback broker")
    return {
        "bootstrap.servers": bootstrap,
        "socket.timeout.ms": 5000,
        "socket.connection.setup.timeout.ms": 5000,
        "log_level": 3,
    }


def consumer(study, bootstrap=BOOTSTRAP):
    return Consumer(
        {
            **base(bootstrap),
            "group.id": "wf-checkpoint-" + study,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "error",
            "allow.auto.create.topics": False,
            "message.max.bytes": 16384,
            "fetch.max.bytes": 262144,
            "max.partition.fetch.bytes": 131072,
            "queued.max.messages.kbytes": 512,
            "fetch.wait.max.ms": 100,
            "enable.partition.eof": True,
        }
    )


def producer(bootstrap=BOOTSTRAP):
    return Producer(
        {
            **base(bootstrap),
            "enable.idempotence": True,
            "acks": "all",
            "message.timeout.ms": 10000,
            "request.timeout.ms": 5000,
            "queue.buffering.max.messages": 256,
            "queue.buffering.max.kbytes": 512,
            "message.max.bytes": 16384,
            "batch.size": 8192,
            "linger.ms": 5,
            "max.in.flight.requests.per.connection": 5,
        }
    )


def watermarks(client, partition, timeout=8):
    """CreateTopics ACK can precede leader readiness; retry only bounded transient errors."""
    deadline = time.monotonic() + timeout
    retry_codes = {
        KafkaError.NOT_LEADER_FOR_PARTITION,
        KafkaError.LEADER_NOT_AVAILABLE,
        KafkaError.UNKNOWN_TOPIC_OR_PART,
        KafkaError._TRANSPORT,
        KafkaError._TIMED_OUT,
    }
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Kafka partition readiness deadline exceeded")
        try:
            return client.get_watermark_offsets(partition, timeout=min(2, remaining))
        except KafkaException as error:
            if error.args[0].code() not in retry_codes or time.monotonic() >= deadline:
                raise
            try:
                client.list_topics(
                    partition.topic, timeout=min(2, max(0.1, deadline - time.monotonic()))
                )
            except KafkaException as metadata_error:
                if metadata_error.args[0].code() not in retry_codes:
                    raise
            time.sleep(0.05)


def identities(store, study, token, create=False, bootstrap=BOOTSTRAP):
    row, _ = store.progress(study)
    names = [row["topic"], row["topic"] + "-late"]
    admin = AdminClient(base(bootstrap))
    metadata = admin.list_topics(timeout=8)
    if create:
        missing = [
            NewTopic(
                name,
                num_partitions=2 if name == names[0] else 1,
                replication_factor=1,
                config={
                    "retention.ms": "-1",
                    "retention.bytes": "-1",
                    "cleanup.policy": "delete",
                    "max.message.bytes": "16384",
                    "segment.bytes": "16777216",
                },
            )
            for name in names
            if name not in metadata.topics
        ]
        if missing:
            for future in admin.create_topics(missing, request_timeout=8).values():
                future.result(timeout=10)
    descriptions = admin.describe_topics(TopicCollection(names), request_timeout=8)
    details = [descriptions[name].result(timeout=10) for name in names]
    if [len(item.partitions) for item in details] != [2, 1]:
        raise Conflict("Broker topic partition count changed")
    ids = [str(item.topic_id) for item in details]
    if not row["topic_id"]:
        client = consumer(study, bootstrap)
        try:
            for index, name in enumerate(names):
                for partition in range(2 if index == 0 else 1):
                    low, high = watermarks(client, TopicPartition(name, partition))
                    if low != 0 or high != 0:
                        raise Conflict("Cannot adopt an unbound nonempty Kafka topic")
        finally:
            client.close()
    store.bind(study, token, metadata.cluster_id, ids[0], ids[1])
    return names


def publish_batch(store, study, token, client, topic, rows, side=False, before_ack=None):
    errors = []

    def acknowledged(error, message, item):
        if error:
            errors.append(str(error))
            return
        try:
            if before_ack:
                before_ack(
                    "before-side-ack" if side else "before-input-ack",
                    {
                        "topic": topic,
                        "partition": message.partition(),
                        "offset": message.offset(),
                        "delivery": item.get("seq"),
                        "id": item.get("id"),
                        "label": item.get("label"),
                    },
                )
            if side:
                store.side_ack(study, token, item["id"], message.offset())
            else:
                store.acknowledge(study, token, item["seq"], message.partition(), message.offset())
        except Exception as failure:
            errors.append(str(failure))

    for item in rows:
        client.produce(
            topic,
            partition=0 if side else item["partition"],
            key=(item["id"] if side else str(item["seq"])).encode(),
            value=item["body"].encode(),
            on_delivery=lambda error, message, item=item: acknowledged(error, message, item),
        )
    remaining = client.flush(12)
    if errors or remaining:
        raise RuntimeError(
            "Kafka acknowledgement incomplete: "
            + (errors[0] if errors else str(remaining) + " records pending")
        )


def publish(store, study, token, bootstrap=BOOTSTRAP, after_ack=None, before_ack=None):
    topic, _ = identities(store, study, token, create=True, bootstrap=bootstrap)
    client = producer(bootstrap)
    while rows := store.pending(study, 100):
        publish_batch(store, study, token, client, topic, rows, before_ack=before_ack)
        if after_ack:
            after_ack(rows)
    store.finish(study, token, "ready")


def relay(store, study, token, bootstrap=BOOTSTRAP, before_ack=None):
    _, topic = identities(store, study, token, bootstrap=bootstrap)
    client = producer(bootstrap)
    while rows := store.side_pending(study, 100):
        publish_batch(store, study, token, client, topic, rows, side=True, before_ack=before_ack)


def consume(
    store,
    study,
    token,
    limit=0,
    rewind=False,
    bootstrap=BOOTSTRAP,
    after_commit=None,
    before_side_ack=None,
):
    topic, _ = identities(store, study, token, bootstrap=bootstrap)
    row, partitions = store.progress(study)
    clients = {}
    count = 0
    last_progress = time.monotonic()
    bounds = {}
    try:
        # Explicit round-robin dispatch prevents one locally prefetched
        # partition from starving the other. Two directly assigned consumers
        # are not a dynamically rebalanced consumer group.
        for part in partitions:
            client = consumer(study, bootstrap)
            clients[part["partition"]] = client
            low, high = watermarks(client, TopicPartition(topic, part["partition"]))
            checkpoint = part["next_offset"]
            if low > checkpoint or high < checkpoint:
                raise Conflict("Durable input offsets are no longer available from this topic")
            bounds[part["partition"]] = (low, high)
            if checkpoint < high or rewind:
                client.assign(
                    [TopicPartition(topic, part["partition"], 0 if rewind else checkpoint)]
                )
        store.capture(study, token, bounds)
        pending = {
            p["partition"]
            for p in partitions
            if p["next_offset"] < bounds[p["partition"]][1] or rewind
        }
        with store.connect() as db:
            last = db.execute(
                "SELECT partition FROM receipts WHERE study=? ORDER BY sequence DESC LIMIT 1",
                (study,),
            ).fetchone()
        turn = 0 if rewind or last is None else 1 - last[0]
        while pending:
            selected = turn if turn in pending else min(pending)
            client = clients[selected]
            message = client.poll(0.5)
            if message is None:
                if time.monotonic() - last_progress > 12:
                    raise RuntimeError(
                        "No broker progress within 12 seconds; committed offsets remain resumable"
                    )
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    # EOF is not a source end marker. A finite replay must consume
                    # its validated explicit marker before its clock can close.
                    _, current = store.progress(study)
                    part = current[message.partition()]
                    if (
                        part["closed"]
                        and message.offset()
                        == part["next_offset"]
                        == bounds[message.partition()][1]
                    ):
                        pending.discard(message.partition())
                    elif time.monotonic() - last_progress > 12:
                        raise RuntimeError(
                            "Broker reached EOF before a validated finite-replay end marker"
                        )
                    continue
                raise KafkaException(message.error())
            if message.offset() >= bounds[selected][1]:
                raise Conflict("Consumer exceeded its captured physical input boundary")
            result = store.apply(
                study,
                token,
                message.partition(),
                message.offset(),
                message.key(),
                message.value(),
            )
            count += 1
            turn = 1 - selected
            last_progress = time.monotonic()
            if after_commit:
                after_commit(count, result)
            reached_high = message.offset() + 1 == bounds[selected][1]
            if reached_high:
                _, current = store.progress(study)
                if not current[selected]["closed"]:
                    raise RuntimeError(
                        "Captured input ended before a validated finite-replay marker"
                    )
                pending.discard(message.partition())
                client.pause([TopicPartition(topic, message.partition())])
            # The broker's group commit follows SQLite. It is operational
            # evidence only; recovery explicitly assigns the SQLite offset.
            if count % 100 == 0 or reached_high or (limit and count >= limit):
                _, current = store.progress(study)
                offsets = [TopicPartition(topic, p["partition"], p["next_offset"]) for p in current]
                committed = client.commit(offsets=offsets, asynchronous=False)
                for p in committed:
                    if p.error:
                        raise KafkaException(p.error)
                    store.checkpoint_broker(study, token, p.partition, p.offset)
            if limit and count >= limit:
                break
        _, current = store.progress(study)
        complete = all(
            p["closed"] and p["next_offset"] == bounds[p["partition"]][1] for p in current
        )
        if complete:
            relay(store, study, token, bootstrap, before_ack=before_side_ack)
        store.finish(study, token, "completed" if complete else "paused")
        return count
    finally:
        for client in clients.values():
            client.close()


def inspect_side(store, study, bootstrap=BOOTSTRAP):
    """Read actual late-topic records through the captured high offsets."""
    row, _ = store.progress(study)
    topic = row["topic"] + "-late"
    admin = AdminClient(base(bootstrap))
    metadata = admin.list_topics(timeout=8)
    details = admin.describe_topics(TopicCollection([topic]), request_timeout=8)[topic].result(
        timeout=10
    )
    if metadata.cluster_id != row["cluster_id"] or str(details.topic_id) != row["late_topic_id"]:
        raise Conflict("Late-topic readback identity differs from the bound study")
    client = consumer(study + "-inspect", bootstrap)
    records = []
    try:
        low, high = watermarks(client, TopicPartition(topic, 0))
        if low != 0:
            raise Conflict("Late topic has lost retained offsets")
        client.assign([TopicPartition(topic, 0, 0)])
        deadline = time.monotonic() + 20
        while len(records) < high:
            if time.monotonic() > deadline:
                raise TimeoutError("Late-topic inspection deadline exceeded")
            item = client.poll(0.5)
            if item is None:
                continue
            if item.error():
                if item.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(item.error())
            if item.offset() != len(records):
                raise Conflict("Late-topic offset gap")
            records.append(
                {
                    "offset": item.offset(),
                    "key": item.key().decode(),
                    "body": item.value().decode(),
                }
            )
        return {
            "topic": topic,
            "cluster_id": metadata.cluster_id,
            "topic_id": str(details.topic_id),
            "captured_high_offset": high,
            "records": records,
        }
    finally:
        client.close()
