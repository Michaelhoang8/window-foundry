# Processing contract

The server owns one workspace lock and at most one worker process. Each study freezes its source manifest, replay plan, configuration, and the SHA-256 inventory of seven processing modules. Changed code cannot silently resume an old study. Source files use LF line endings through `.gitattributes`; byte hashes are part of the method identity.

## Transactions and delivery

Each study gets a UUID and two topics: two input partitions and one late-output partition. Cluster ID and topic UUIDs are persisted and checked on reconnect. Newly bound topics must be empty. Two directly assigned consumers dispatch records round-robin when available; there is no group rebalance implementation. Actual receipt order is retained so cross-partition watermark decisions are independently reproducible.

The publisher records Kafka acknowledgement callbacks in SQLite. A crash between broker acceptance and that transaction can produce duplicates on retry. Producer idempotence helps within a session but does not close this cross-process window. Immutable delivery sequence, key, body hash, and source event ID distinguish physical retries from authored duplicate observations.

For each input, one `BEGIN IMMEDIATE` transaction includes its physical receipt, logical delivery identity, source deduplication, window aggregate, late-output outbox, watermark, and next offset. Before-commit failure exposes none of those effects. Kafka consumer-group commits happen afterward; they are diagnostic progress, not restart authority. Restart seeks from SQLite. A repeated physical offset must match its original key/body hash.

Late-output publication has the same broker-accept/local-ACK crash window. Its key is the source event ID, and the body contains the immutable decision. The demonstrated guarantee is idempotent local effects with at-least-once Kafka output, not exactly-once transport.

## Event time

UTC_DATE is interpreted as UTC after checking component fields and the half-open 2024 range. Window width is 3, 6, 12, or 24 hours, with interval `[start, end)`. Against the watermark **before** a record:

1. If `watermark >= end + allowed_lateness`, retain it as expired without changing the aggregate.
2. Otherwise, if `event_time < watermark`, accept it as late and update the open window.
3. Otherwise, accept it on time.

Then advance its partition maximum and shared watermark. An open partition's clock is its greatest event time minus the disorder allowance, clamped at the source range start. An uninitialized partition holds the start. The shared clock is the nondecreasing minimum. **There is no idle timeout**: a stalled partition holds progress.

Only a source-bound end received after all planned partition deliveries closes it. A closed clock advances beyond the final source window plus lateness. Exact known retries remain harmless after closure; unrecognized new input does not become a valid observation.

Logical closure and physical draining differ. Every consume invocation captures both Kafka high offsets, verifies the acknowledged suffix still exists, and drains through those bounds even after end markers. Completion requires both logical ends and all input/outbox ACKs. External appends after that finite capture are outside its completion claim; a later explicit consume/rewind can inspect a new capture. This is not background live ingestion.

Temperature uses exact signed integer tenths of a degree Celsius. A null increments observation count but not valid count, sum, minimum, or maximum. Non-null flags are counted without inventing quality rankings. All 8,777 selected public temperatures are present and all temperature flags are null; separate authored tests exercise nulls and flags.

## Ownership and limits

A unique SQLite worker token fences writes. Pause invalidates it before terminating the exact owned process handle. The worker watches owned stdin; EOF exits it. Windows launches the underlying interpreter directly to avoid a venv redirector PID mismatch. Execution is bounded to five minutes. This is one local controller per workspace, not a distributed lease service.

HTTP binds loopback, checks Host/Origin and exact routes, rejects duplicate JSON keys, nonfinite values and malformed length framing, and bounds bodies to 64 KiB with an absolute deadline. It has no authentication, TLS, hostile filesystem sandbox, or Internet deployment claim.

Studies are capped at 24. Frozen input size, wire bodies, worker count, producer queue and HTTP concurrency are bounded. The 768 MiB container setting limits the broker, not total host memory or filesystem cache. Workspace files, retained actions, Kafka logs and volumes persist and can grow across operations; this is not indefinitely bounded production retention.

The single experimental native broker has replication factor one. Process restart evidence is not power-loss durability, multi-node availability, network-partition consensus, production throughput, or real-time timing evidence. The project executes Kafka and Python; it does not execute Flink, Spark, AWS, or Kubernetes.
