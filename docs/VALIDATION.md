# How it was tested

The saved run used Python 3.13 on Windows and a real Kafka broker in Docker. GitHub repeats the whole thing on Linux at every push.

The complete event log is [qualification.json](validation/qualification/qualification.json). Its seven processing-module hashes bind the captured method. Inputs are the actual frozen observations; failures and delivery perturbations are authored fixtures.

| Experiment | Observed boundary |
| --- | --- |
| Input accepted before local ACK; owned stdin closed | Worker exited 71 with zero local ACKs. Retry produced physical duplicates. This tests parent-pipe EOF, not an independently killed parent process. |
| First finite end accepted before local ACK; worker killed | Retry left duplicate records after the logical end. Completion drained through both captured physical highs. |
| Kill before input transaction 33 commits | 32 receipts and checkpoints `[16, 16]` survived; transaction 33 had no partial effects. |
| Kill after another 256 committed records | 288 receipts; SQLite offsets `[144, 144]`, Kafka group offsets `[116, 116]`. Resume used SQLite. |
| Kill owned broker, attempt consumption | Actual Kafka transport failure, unchanged 288 receipts. Restart retained cluster/topic identities and resumed. |
| Kill after side-topic acceptance before local ACK | Retry produced 620 physical output records for 520 unique outbox effects, with 100 duplicates. |
| Re-read actual input from zero | All 9,110 records read; no changed receipts, aggregates, source decisions, quarantine or outbox effects. |
| Ordered source control | 8,777 on-time observations, two ends, no late output. |

The recovered stress run has 8,257 on-time, 409 accepted late, 111 expired, 214 authored duplicate-event, 114 duplicate-delivery, three quarantine, and two end receipts. Its 8,777 unique source events yield 1,464 window aggregates. Both physical next offsets equal their captured highs `[4499, 4611]`.

These counts are the retained interleaving, not a universal expectation. A different retry history can change cross-partition receipt order and the watermark at an observation's arrival. The verifier independently reduces the actual order; it does not hardcode these decision totals as an engine correctness oracle.

Full compressed exports retain every input delivery, receipt, observation, window and outbox row. Separate late-topic captures retain actual readback offsets/bodies and topic identity. The independent reports check both partial recovery states and the final/replayed/ordered states:

- [Before-commit oracle](validation/qualification/before-commit-recovery-oracle.json)
- [After-commit oracle](validation/qualification/after-commit-recovery-oracle.json)
- [Recovered stress oracle](validation/qualification/recovered-stress-oracle.json)
- [Replayed stress oracle](validation/qualification/replayed-stress-oracle.json)
- [Ordered control oracle](validation/qualification/ordered-oracle.json)

## Reproduce

```sh
python scripts/verify.py docs/validation/qualification/recovered-stress.json.gz --side docs/validation/qualification/recovered-stress-late-topic.json.gz
python scripts/qualify.py --workspace .runtime/new-drill --output .runtime/new-evidence --broker-restart
```

The second command uses the actual broker and deliberately restarts only the owned container. It must run without another active Window study. It refuses to replace evidence. [Runbook](RUNBOOK.md) documents ownership and recovery.

## What this doesn’t show

No physical power loss, fsync hardware fault, distributed rebalance, multi-broker failover, production performance, live weather latency or cloud service was tested. A one-node development broker and a SQLite WAL transaction are the actual boundary. Broker memory is container-limited; the host and filesystem cache are not covered by that memory limit. Browser screenshots and downloaded exports are documented separately from these scripted faults.
