# Offset Harbor

[![CI](https://github.com/nullviper1/offset-harbor/actions/workflows/ci.yml/badge.svg)](https://github.com/nullviper1/offset-harbor/actions/workflows/ci.yml)

**Which Kafka offset can the standby consumer start from without losing work or repeating an irreversible action?**

An orders projection has already reserved stock for one request. A later reservation is still pending. The standby group's checkpoint says to replay both. Rewinding can repeat the first reservation after its deduplication key expires. Starting at the end skips the second one.

Offset Harbor compares a bounded standby log with a business ledger, computes a safe next offset for each partition and rehearses the recovery in dependency order. It withholds the entire reset file if any partition has no safe start. An operator can roll back the rehearsal until the first new effect. After that, the reviewer must reconcile forward.

The service writes only to local SQLite. It has no production Kafka connector, consumer credentials or permission to move traffic. The optional integration test creates its own isolated Kafka broker and runs a dry run.

![Offset Harbor giving a safe next offset, and holding when protection has expired](docs/demo.png)

*Drawn from the real output of `offset-harbor demo`.*

## See the decision

From the repository root with Python 3.12, create a local environment. In PowerShell use `.\.venv\Scripts\Activate.ps1` for activation.

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install --require-hashes -r requirements-dev.txt
python -m pip install --no-deps --no-build-isolation .
offset-harbor demo
offset-harbor plan fixtures/before north staff private/first
```

```text
covered | pending | rules none | waves 3
  p0 checkpoint=0 interval=[1,1] next=1
  p1 checkpoint=2 interval=[1,1] next=1
expired | blocked | rules R2 | waves 0
  p0 checkpoint=0 interval=[3,1] next=hold
  p1 checkpoint=2 interval=[1,1] next=hold
```

Open `private/first/review.html` locally for the monochrome review. Inspect [the source manifest](fixtures/before/control.json), [business ledger](fixtures/before/ledger.ndjson), [plan](reports/plan.json) and [dry-run CSV](reports/reset.csv). Use a new output directory for every plan.

In partition 0, offset 1 must run and offset 2 has already succeeded. If protection at offset 2 expires during the recovery window, the minimum safe start becomes 3, above the maximum of 1. No single reset can fix that. The operator needs new evidence or a reviewed reconciliation. Partition 1 stays on hold too.

## Evidence from real event sequences

We used [UCI's shopping clickstream](https://doi.org/10.24432/C5QK7X) to preserve session lengths, repeat views and ordering. We modeled offsets, side effects, deduplication and recovery objectives. The data contain no production failover labels.

| Strategy | Unsafe starts | Avoidable holds |
|---|---:|---:|
| Use saved checkpoint | 11,762 | 0 |
| Start at the beginning | 18,984 | 0 |
| Start at the first pending effect | 3,164 | 0 |
| Compute a safe interval | 0 | 0 |

Across **165,474 events in 24,026 sessions**, exhaustive replay tested **189,500** possible starts. Offset Harbor corrected 8,598 unsafe checkpoints and withheld 3,164 impossible restarts. It matched the independent replay on every modeled session. The first local run measured **0.1774 ms p95** for planning per session. A first-pending lookup was cheaper at 0.0077 ms p95. See the [method, limits and commands](docs/measurement.md), [first result](reports/benchmark.json) and [repeat](reports/repeat.json).

## How it fits

```mermaid
flowchart LR
  S[Independent source manifest] --> P[Planner]
  T[Target offsets and event IDs] --> P
  E[Business ledger] --> P
  P --> D[Review report and dry-run CSV]
  D --> R[Reviewer]
  R --> A[Signed FastAPI commands]
  W[Fencing and readback witness] --> A
  O[Drill operator] --> A
  A --> J[(SQLite journal)]
  J --> V[Signed historical receipt]
  W --> V
```

```mermaid
stateDiagram-v2
  [*] --> pending: valid bounded plan
  pending --> approved: reviewer
  approved --> fenced: witness verifies inactivity
  fenced --> replaying: operator begins
  replaying --> replaying: next dependency wave
  replaying --> complete: independent readback
  fenced --> rolled_back: no new effects
  replaying --> isolated: drift or interrupted handoff
  isolated --> pending: anchored successor and higher epoch
```

[Confluent](https://docs.confluent.io/cloud/current/multi-cloud/cluster-linking/dr-automatic-failover-tutorial.html) describes duplicate processing during failover. [Amazon MSK](https://docs.aws.amazon.com/msk/latest/developerguide/msk-replicator-bp-multi-region.html) calls for idempotent consumers. [The Goldman Sachs migration account](https://aws.amazon.com/blogs/big-data/how-goldman-sachs-migrated-from-their-on-premises-apache-kafka-cluster-to-amazon-msk/) describes the tradeoff between replaying history and rebuilding downstream state. Keep those replication controls. Use this rehearsal when effects live outside Kafka and the team can independently establish which writes took effect.

## Threat model

| Failure | Response | What the owner must establish |
|---|---|---|
| Stale checkpoint or expired deduplication | Compute both bounds and withhold impossible starts | Durable business identities and conservative guard lifetimes |
| Missing partition, changed order or copied record | Check expected partition set, sequence, unique effects and source digest | Trusted source cut and complete non-compacted log |
| Cross-partition prerequisite or loop | Combine FIFO and dependency edges and stop on a cycle | Complete dependency declaration |
| Split ownership | Require an inactive target, fenced source and matching epoch before replay | Independent observation of exclusivity |
| Replay or revoked participant | Single-use command proof and live participant checks | Host, keys and clock under separate custody |
| Partial replay | Commit a whole wave atomically and prevent simple rollback after new writes | Reconcile external outcomes before the next epoch |

## Local service

```sh
docker compose build
docker compose run --rm -T --no-deps api offset-harbor init /state/app.db
docker compose up -d --no-build --wait
curl -fsS http://127.0.0.1:8796/healthz
```

Initialize once on an empty volume. For the signed drill, isolated broker check, removal and upgrades see the [operator guide](docs/operations.md). See [contracts and safety argument](docs/contract.md) for the exact inputs, timing semantics and authenticated API. Review [security boundaries](SECURITY.md) before using client data. The MIT license covers the code. The optional dataset has separate attribution and terms.
