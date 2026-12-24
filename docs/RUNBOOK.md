# Local operator runbook

Use the setup in the [README](../README.md). Commands run from the repository root with its environment active.

## Inspect and recover

1. Create a study with immutable source, scenario and window policy.
2. Publish its finite plan to its own Kafka topics.
3. Read 240 records. Local next offset, captured high, Kafka group commit and maximum event timestamp remain separate.
4. Inspect the weekly trace, window ledger, late/expired table and quarantine. Broker receipts show recent physical records; the full export retains all of them.
5. Read to end: both finite ends, captured offsets and side-output ACKs must complete.
6. Download JSON and run `python scripts/verify.py PATH_TO_EXPORT.json`. Supply an actual late-topic readback using `--side` when available; browser JSON alone is not downstream delivery proof.

Pause fences writes before stopping. Kill worker terminates the exact child process and retains its checkpoint. Resume uses SQLite even when Kafka group offsets lag. Rewind reads retained Kafka input from zero and checks original receipts; it does not erase or recompute history.

## Owned resources

`python scripts/broker.py status` inspects only `window-foundry-kafka`. Its `logs`, `stop`, `start` and `kill` actions check the ownership label. Volume: `window-foundry-kafka-data`. Host port: loopback 19110. Limits and pinned digest are in [broker.py](../scripts/broker.py).

Stopping preserves the volume and workspace. Replaced cluster/topic identities fail closed for old studies. Do not manually adopt another topic UUID or edit checkpoint rows. A new experiment gets a new study or workspace.

Start waits for actual Kafka metadata, not just Docker's running flag. Its 45-second protocol readiness budget fails with the owned container state and log tail if startup exits or remains unavailable. An authorization failure is reported immediately. Hosted CI retains broker logs alongside worker logs for startup diagnosis.

The experimental native image is downloaded by Docker when absent. Retention is disabled for finite studies; accumulated logs and workspaces are not automatically pruned. Inspect volume usage before repeated drills. There is intentionally no broad destructive cleanup command.

## Actual failure drill

```sh
python scripts/qualify.py --workspace .runtime/drill-unique --output .runtime/evidence-unique --broker-restart
```

Run while no other Window study is active. The harness uses fresh directories, CLI-only gates, and exact owned process handles. It closes worker stdin before the first input ACK, kills before an end ACK, kills before a database commit, kills after committed effects, makes a real failed connection to the stopped owned broker, restarts it, and kills before side-output ACK persistence.

Exports include fault times, actual PIDs, offsets, topic identities, original-source reducer reports and separate Kafka side-topic readbacks. Gates are controlled test fixtures, not observed production incidents. Process kills do not test power interruption or storage hardware durability.

## Diagnose

| State/error | Action |
| --- | --- |
| Broker transport failure | Start the owned broker and retry; preserve SQLite. |
| Controller already owns workspace | Stop that server normally or choose a new workspace. |
| Processing source changed | Keep historical evidence; restart server and create a new study. |
| Cluster/topic identity differs | Preserve old evidence; do not adopt replaced broker data silently. |
| Acknowledged suffix unavailable | Investigate owned storage; never advance offsets manually. |
| Partition waiting/open | It holds the clock; no idle timeout will close it. |

The supported boundary is one trusted local controller and its own broker data, not concurrent hostile edits to database or source files.
