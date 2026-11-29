# Validation evidence

Local qualification completed on 2026-11-29 with Python 3.13 on Windows and the actual isolated Apache Kafka native broker in Docker. [Runtime and broker identities](validation/broker-provenance.json) retain the digest, resource limits and loopback binding. Hosted [run 46324462581](https://github.com/Michaelhoang8/window-foundry/actions/runs/46324462581) subsequently passed all three jobs at commit `c41ac205d4d012e603ed39553b372edda7a4eadf`: Windows/Linux portable checks and the actual Ubuntu 24.04 broker recovery drill. [Exact hosted evidence](validation/ci/run.json) retains five full exports, late-topic readbacks, original oracle reports and a separate local re-verification of every downloaded report against current source hashes.

## Automated checks

[tests.json](validation/tests.json) records the executed commands and scope:

- **36 Python tests:** 26 source/state/HTTP/process-ownership cases plus one valid retained-evidence case and nine mutations of actual qualification exports.
- **15 preserved legacy tests:** actual local HTTP, out-of-order aggregation, atomic batches, concurrent retries, projection repair and persistence.
- **3 Node tests:** stale study/list response fencing and UTC/null display. These execute frontend functions in a host VM, not a browser.
- JavaScript syntax checks for current and legacy interfaces.

Four subsequent broker-startup tests verify that Docker's running flag is insufficient, transient connection refusal is retried only within the readiness budget, early container exit includes stderr diagnostics, and authorization failures do not retry. Together with the original 36, the hosted portable suite has 40 Python cases. The first hosted broker job failed before its first input ACK with a refused connection; that artifact did not retain container logs. The helper now waits for Kafka protocol metadata and CI retains broker logs. [Startup follow-up](validation/startup-followup.json) records the initial evidence, local checks, and successful hosted rerun. No processing module or original captured study was changed by this startup fix.

The verifier rejects changed aggregates, missing receipts, altered watermarks, incomplete physical capture, wrong source identity, missing processing hashes, incorrect output ACK offsets, changed Kafka output bodies and replaced late-topic identity. It imports no application modules. Current source hashes must match the retained study; historical verification is an explicit separate option, never silently substituted.

[Source review](validation/source-review.json) independently decodes all original ECCC pages. [Core review](validation/independent-review.json) records a second reviewer's source inspection and 26 temporary tests, without claiming that reviewer ran the live broker drill. [Legacy preservation](validation/legacy-preservation.json) compares original files against baseline Git blobs.

## Actual process and broker drill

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

## Actual browser walkthrough

The [browser session record](validation/browser-session.json) is separate from the scripted failure qualification. Through actual visible controls, the reviewer created **Calgary / browser recovery**, selected stress delivery with 6-hour windows, 6-hour grace and 2-hour disorder allowance, published 8,996 records, read 240, continued processing, and killed worker PID 27836. Local next offsets were `[370, 370]` while Kafka group offsets were `[320, 320]`. Resumed worker PID 19828 completed at `[4446, 4550]` with both captured highs and broker commits aligned.

The native JSON download is retained as [browser-study.json.gz](validation/browser-study.json.gz). Gzip wraps the exact downloaded bytes with a deterministic timestamp; no JSON rewrite occurred. Original and compressed hashes are in the session record. The [independent oracle](validation/browser-oracle.json) verifies 8,996 receipts, all 8,777 source observations and 1,464 aggregates. A separate read-only Kafka capture verifies all **527 physical side-topic records for 527 unique effects**, bound to the downloaded cluster/topic IDs.

The reviewer inspected source/gaps, a window detail, late/expired rows, broker receipts and quarantine. [Ten genuine screenshots](screenshots/manifest.json) retain image dimensions and current UI hashes. The 390 × 844 mobile viewport had a 375-pixel document width with no horizontal overflow; Literata and Inconsolata loaded, and no browser console errors or warnings were observed. These captures are from the current implementation, while legacy screenshots remain historical. No new legacy screenshot or browser recording is claimed.

## Limits

No physical power loss, fsync hardware fault, distributed rebalance, multi-broker failover, production performance, live weather latency or cloud service was tested. A one-node development broker and a SQLite WAL transaction are the actual boundary. Broker memory is container-limited; the host and filesystem cache are not covered by that memory limit. Browser screenshots and downloaded exports are documented separately from these scripted faults.
