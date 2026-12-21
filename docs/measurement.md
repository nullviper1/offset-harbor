# What was measured

[Clickstream Data for Online Shopping](https://doi.org/10.24432/C5QK7X), UCI Machine Learning Repository (2019), [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). We use the original shopping session IDs, sequence numbers and product codes to derive aggregate results. Changes comprise projection, hashing, synthetic offsets, deterministic fault assignment and effect-state simulation. The archive is fetched separately. No source data are included in the repository.

```sh
python scripts/evaluate.py private/clicks.zip --fetch --out private/run.json
python -m scripts.verify private/run.json
```

Omit `--fetch` for offline reuse. The expected ZIP SHA-256 is `de43f67460aeb49fd879cb7db3d7d654a5f83e8d6ec466820573ef8a6255a7c6`. The evaluator checks it before parsing. A replacement archive must be reviewed. The manual CI job downloads the same source and compares non-timing fields.

## Design

The 165,474 lines form 24,026 sessions of one to 195 records, median four. There were 17,129 views beyond the first view of a given product in a session. Preserve each as a separate event. Every session had a complete one-based sequence. The archive has no Kafka data or incident labels.

For each session model a single dense partition starting at zero. Initially the first floor(n/2) effects have completed. The saved checkpoint is that count. The session ID modulo five selects an aligned checkpoint, one step behind, one step ahead, a protected out-of-order completion or an expired out-of-order completion. Clip saved offsets to the window. The last two profiles mark the event one beyond the first pending event as applied if it exists. Set protection to 15 seconds or zero respectively against a 10-second recovery window. The profile can degenerate on short sessions. All measured source and target sequences align. Set lag to zero, startup to 100 ms and per-step cost to 10 ms. These are model inputs.

The independent oracle tries every start from zero through the end. It copies the applied set, executes each selected suffix, rejects a repeat without sufficient guard coverage and checks for all expected effects. It does not use the planner's interval calculation. A restart is unsafe if it is absent from this feasible set. An avoidable hold means that at least one valid start exists. The separate detection metric treats an unsafe saved checkpoint as positive and a correction or refusal as detection. The baseline that never changes a checkpoint has no positive predictions. Its precision is recorded as zero by convention.

| Method | TP | FP | FN | TN | Precision | Recall | F1 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Saved | 0 | 0 | 11,762 | 12,264 | 0 | 0 | 0 |
| Earliest | 10,563 | 8,227 | 1,199 | 4,037 | .5622 | .8981 | .6915 |
| First pending | 8,598 | 0 | 3,164 | 12,264 | 1 | .7310 | .8446 |
| Interval | 11,762 | 0 | 0 | 12,264 | 1 | 1 | 1 |

The interval FPR was 0/12,264. Of the 189,500 starts, 20,862 were feasible. Each feasible session had one valid start in this particular model. The 3,164 impossible sessions are quarantined. For a separate small-state check, pytest enumerates all 243 five-event combinations of applied unguarded, pending and applied protected state, including cases with several valid starts.

## Cost and limits

Windows CPython 3.12.16, nearest rank, 24,026 measurements per method, wall-clock `perf_counter_ns`. First run p50/p95/p99 for a plan was 0.0572/0.1774/0.3914 ms. Second run p95 was 0.1499 ms. First-pending lookup and exhaustive enumeration took 0.0077 and 0.0329 ms p95 respectively. The full first run including archive parsing and the oracle took 6.226 seconds. The planner performs additional hashing, dependency checks and reporting. On these small logs even exhaustive enumeration is cheaper. All non-timing fields matched on the second run.

Plan timing excludes model construction, authentication, SQLite writes, broker latency, host startup and human review. The independent replay checks only one-partition skip/repeat behavior on constructed states. Scores cannot estimate an outage rate or field detection performance. Cross-partition dependencies, migration failure, stale readbacks, 16,000-event bounds, retries and rollback are separate controlled tests. The Kafka smoke test verifies CSV interpretation against synthetic offsets only. No multi-region outage or customer failover was executed.
