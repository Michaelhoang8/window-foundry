# Window Foundry

A broker-backed event-time workbench for **8,777 real ECCC hourly observations** from Calgary in 2024. Inspect readings, choose a window policy, replay authored delivery delays through a local Kafka broker, and follow the watermark, durable checkpoints, late outputs, and crash recovery.

![A week of Calgary air temperature replayed through Kafka, with late and expired readings marked](docs/screenshots/readme-hero.png)

<sub>[Full screen](docs/screenshots/replay.jpg)</sub>

The main view is a weekly temperature trace with an annual overview. A window ledger and partition offsets sit beside the actual processing controls. **Literata** and **Inconsolata** are bundled locally under the SIL Open Font License.

Data Source: Environment and Climate Change Canada. Weather observations are real; delivery delays, duplicates, malformed messages, and failures are controlled project fixtures. This is historical replay, not live weather delivery.

## Run locally

Requirements: Python 3.13, Docker with Linux containers, and a modern browser. Node 22 is used for frontend checks. No credentials, paid service, or cloud deployment is required.

```sh
python -m venv .runtime/venv
```

Activate with `.runtime\venv\Scripts\Activate.ps1` on PowerShell, or `source .runtime/venv/bin/activate` on Linux/macOS, then:

```sh
python -m pip install -r requirements.txt
python scripts/broker.py start
python -m foundry.server --workspace .runtime/demo --port 8910
```

Open **http://127.0.0.1:8910**. Create a study, publish the finite replay, then choose **Read 240** or **Read to end**. Inspect windows, late records, physical receipts, and quarantine. The source drawer exposes seven missing UTC hours and original metadata. Export the complete study as JSON.

Optional: before starting the server, `python scripts/seed_demo.py --workspace .runtime/demo-final` creates a completed late-arrival study and a separate 240-record checkpoint study using the actual broker. Start the server with that workspace afterward. The seed refuses to replace existing state.

Stop the server with Ctrl+C. `python scripts/broker.py stop` stops only the named project broker and retains its volume. It has a **768 MiB hard container memory limit, one CPU, and a loopback-only listener**. Its pinned Apache Kafka native image is experimental and intended for local development. See the [runbook](docs/RUNBOOK.md).

## Implemented workflow

- Two real Kafka input partitions, explicit direct-assignment consumers, and a separate late-event topic.
- Exact integer temperature aggregates with explicit null and flag semantics.
- Minimum-of-partitions watermark; idle partitions hold progress, validated finite ends close them.
- One SQLite transaction for receipt, source deduplication, aggregate, late-output outbox, and next offset.
- At-least-once publication with duplicate detection, topic identity binding, and generation-fenced workers.
- Actual worker process pause/kill/resume, retained checkpoints, and offset-zero replay.
- Completion drains captured physical high offsets, including retry duplicates after logical end markers.
- An independent verifier reconstructs the plan and every receipt directly from frozen ECCC pages.

This is a bounded local processor, not Flink, multi-broker high availability, or an exactly-once Kafka delivery claim. [Architecture and limits](docs/ARCHITECTURE.md) describe the transaction boundary.

## Evidence

The [retained qualification](docs/validation/qualification/qualification.json) exercises real broker traffic and owned process failures. Its recovered run has **9,110 physical input receipts**, **8,777 unique source observations**, **409 accepted late observations**, and **111 expired observations**. The late topic has **620 physical records for 520 unique effects** after injected acknowledgement loss. Re-reading all input offsets changes no database effects. These counts describe that retained interleaving, not every execution.

An ordered control processes all 8,777 observations on time. Independent reduction verifies partial transaction-recovery snapshots and both complete runs. [Validation details](docs/VALIDATION.md) distinguish actual execution from fixture tests.

A separate [actual browser walkthrough](docs/validation/browser-session.json) created a stress study, published 8,996 records, read a partial checkpoint, killed its active worker, resumed, and downloaded the completed study. Its [unaltered native download, gzip compressed](docs/validation/browser-study.json.gz) and [independent oracle](docs/validation/browser-oracle.json) reconcile all 8,777 observations, 1,464 windows, exact checkpoints `[4446, 4550]`, and a separate readback of all 527 late-topic records. These browser counts differ from the deliberate ACK-loss qualification above because that drill creates additional physical retries.

![Actual killed-worker state with retained local offsets and lagging Kafka group commits](docs/screenshots/recovery.jpg)

```sh
python -m unittest discover -s tests -v
npm run check
npm test
python scripts/verify.py docs/validation/qualification/recovered-stress.json.gz --side docs/validation/qualification/recovered-stress-late-topic.json.gz
```

For a fresh broker failure drill, use new directories:

```sh
python scripts/qualify.py --workspace .runtime/my-drill --output .runtime/my-evidence --broker-restart
```

This deliberately stops and restarts **only** `window-foundry-kafka`; do not run it while another Window Foundry study is active. CI runs temporary tests on Windows and Linux and real-broker recovery on Linux.

Hosted [run 46324462581](https://github.com/Michaelhoang8/window-foundry/actions/runs/46324462581) passed all three jobs at commit `c41ac205d4d012e603ed39553b372edda7a4eadf`, including the full Ubuntu broker/process drill. Its [retained exports, original oracle reports and independent re-verification](docs/validation/ci/run.json) reproduce the local recovery result against the same source and processing identities. Broker startup now waits for actual protocol metadata; Docker's running flag alone is insufficient.

## Context

The scope follows [Affirm Software Engineer I, Backend (Streaming Infra)](https://job-boards.greenhouse.io/affirm/jobs/8201471003): event processing, Kafka, Python, reliable infrastructure, and testing. The posting requires prior backend work or internship experience despite its Engineer I title. This is an independent portfolio project, with no employer or government affiliation.

[Job source](docs/job-source.json) · [Interview guide](docs/INTERVIEW.md) · [Data provenance](docs/DATA.md)

The original Python/SQLite application and tests remain under [legacy/](legacy/README.md). Run it separately from that directory with `python run.py --port 8000`; it uses fictional manually entered events and no Kafka. Historical legacy screenshots describe that implementation only.

Project code is MIT licensed. ECCC data, fonts, and dependencies retain their own terms: [THIRD_PARTY.md](THIRD_PARTY.md).

<details>
<summary>Actual workflow screenshots</summary>

All ten captures show the running Kafka-backed application. The [screenshot manifest](docs/screenshots/manifest.json) retains exact bytes, dimensions, meanings, and UI source hashes. Historical legacy screenshots remain separately labeled in the legacy documentation.

![Immutable replay settings](docs/screenshots/settings.jpg)
![Paused after a partial input read](docs/screenshots/checkpoint.jpg)
![Original ECCC source selection and seven absent UTC hours](docs/screenshots/source.jpg)
![Exact integer window aggregate and closing boundary](docs/screenshots/window-detail.jpg)
![Accepted late and expired observations](docs/screenshots/late-records.jpg)
![Actual physical broker receipts](docs/screenshots/broker-receipts.jpg)
![Three explicitly authored malformed messages in quarantine](docs/screenshots/quarantine.jpg)
![Mobile source trace and controls](docs/screenshots/mobile.jpg)

</details>
