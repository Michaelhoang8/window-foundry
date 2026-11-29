# Talking through Window Foundry

## A 45–60 second explanation

“I built an event-time workbench around real hourly ECCC observations from Calgary. I wanted the reliability boundary to be visible, so it publishes to an actual local Kafka broker and processes records in a separate Python worker. The graph shows readings while the ledger shows what was accepted, accepted late, or expired.

“The important design choice is that receipt, deduplication, aggregate update, late-event outbox and next offset commit in one SQLite transaction. I tested the awkward crash points on both sides, lost broker acknowledgements, and a broker restart. An independent script reconstructs the source and replays every receipt to check the result. Weather values are real; delivery delays and failures are explicitly authored fixtures.”

## Follow-up questions

**Why Kafka?** Real partition offsets, retained replay, topic identities and ACK loss expose boundaries an in-memory queue would miss. Broker and worker are separate processes. The native image keeps local resources modest; it is experimental, not a production recommendation.

**Exactly once?** Not transport. The broker may accept a record before SQLite stores its ACK. After a kill, retry can create another physical record. Source identities and the transaction make local effects idempotent. Late output is at least once: the retained drill had 620 physical records for 520 unique effects. A downstream consumer still needs idempotency.

**Why the minimum watermark?** Each partition tracks maximum event time minus allowance. The minimum stops a fast partition prematurely closing windows while another lags. Uninitialized or idle partitions hold progress. Finite end markers close them, but completion still drains captured physical offsets because ACK loss can leave retries after those markers.

**What is accepted late versus expired?** A reading behind the arrival watermark can still update an open window. Once the watermark reaches window end plus grace it becomes expired, retained without changing the aggregate. The decision and its arrival watermark are exported.

**What source issue mattered?** The API's generic instant field is LOCAL_DATE. I selected UTC_YEAR and checked explicit UTC fields and bounds. Station metadata unexpectedly says CST, so I preserved it rather than inventing a correction. There are seven absent hours among 8,784 expected slots, never zero-filled. Precision is validated before float conversion.

**How was recovery verified?** The drill killed before commit and after commit while the group offset lagged, resumed from SQLite, restarted the real broker, forced an output duplicate, then re-read all inputs. An independent reducer starts from original source pages and checks exact integer aggregates, every receipt decision, outbox bodies and offsets. Mutation tests reject altered evidence.

**What remains before production?** Distributed partition ownership, replication, encrypted authenticated transport, retention, monitoring, schema evolution and capacity work. This is a single-controller local processor with direct assignment and one broker. It demonstrates neither Flink/AWS/Kubernetes nor production throughput or high availability.

## Files to show

- [Atomic effects and completion](../foundry/store.py)
- [Kafka publication and replay](../foundry/kafka.py)
- [Owned lifecycle](../foundry/runtime.py) and [worker gates](../foundry/worker.py)
- [Source validation](../foundry/source.py) and [independent reducer](../scripts/verify.py)
- [Actual failure drill](validation/qualification/qualification.json) and [validation scope](VALIDATION.md)

Run `python scripts/verify.py docs/validation/qualification/recovered-stress.json.gz --side docs/validation/qualification/recovered-stress-late-topic.json.gz` for a reproducible local demonstration.

Screenshots document app use, not manual collection of weather observations or employment at Affirm. The [job source](job-source.json) is a requirements mapping, not an affiliation.
