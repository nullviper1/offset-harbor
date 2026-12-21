# Restart and evidence contract v1

## Files and identities

A scope is one tenant, one audience, one consumer group and one topic. Keep a separate audience for every independent group/topic pair. Each attempt uses a higher fencing epoch confirmed outside the service. An audience does not establish who owns a live cluster.

Use [the example directory](../fixtures/before) as the specification alongside the [packet schema](packet-v1.schema.json). Export at a quiescent cut from a replicated, non-compacted log. The pilot supports a single target occurrence per logical effect, one fully represented contiguous window per partition, up to 512 partitions and 16,000 events total. Offset integers are bounded at 2^53−1. Only use stable opaque effect IDs. Multiple visits to the same product are different effects.

* `control.json` carries the group, topic, epoch, partition count, completeness assertion and budgets in milliseconds. Each partition declares its start inclusive, end exclusive, independent ordered source hash and observed replication lag. Lag is the elapsed difference between source and replicated watermarks at the cut. The owner must align clocks and establish watermark semantics. An idle topic needs a heartbeat or equivalent evidence. Never infer recovery point from offset distance.
* `checkpoints.csv` uses Kafka's single-group, three-column export order without a header. Each row contains topic, partition and the saved **next** offset. Translate to the target offset space first. A stale cursor is evidence for comparison. The planner can correct it even when the original cursor is outside the available range.
* `ledger.ndjson` joins target positions with a customer-owned external effect ledger. Each row includes partition, offset, effect ID, a 64-character lowercase SHA-256 fingerprint, state, remaining guard lifetime in milliseconds and the IDs of prerequisites. The source digest is SHA-256 of canonical `[partition, [[effect,fingerprint],...]]` in source order. Compute it independently. This permits changed offset numbers while checking content and order. A digest generated solely from the target provides no independent assurance.
* State is `applied`, `pending` or `unknown`. A pending effect needs an explicit null guard. A missing guard on an applied effect provides zero replay protection. A usable guard is a proven lower bound **from the instant of fencing** that lasts strictly beyond the entire RTO. The witness must reject a stale plan if coverage shrinks. A guard means that an exact replay cannot perform the external write again.
* The end positions and post-recovery CSV are collected separately. The positions file contains the ordered `positions` array from [the observation schema](observation-v1.schema.json). The headerless readback CSV has one effect ID and its fingerprint per row. The ledger hash covers sorted pairs, including multiplicity. Require a fresh independently measured lag and a positive exclusivity assertion.

Each input and the assembled packet must fit the limits enforced by the CLI. The API limits each full JSON envelope to 16 MiB. Reduce the bounded window only when earlier and later history can be independently accounted for. No fragmented or filtered history is inferred.

## Why a safe interval exists or fails

For a partition with available range [start,end), a candidate next offset x replays every offset at or above x. The candidate may equal end.

1. Every pending event must be replayed. Thus x cannot exceed the earliest pending offset. If none are pending the upper bound is end.
2. Every applied event without durable replay protection must be skipped. Thus x is at least one plus the last such offset. If there is none the lower bound is start.
3. Given unique effects and exact alignment, these conditions are sufficient for the skip/repeat constraint. The planner chooses the upper bound to minimize extra work. An empty interval blocks the whole scope.
4. Build a graph on the selected suffixes. A partition predecessor must finish first. Each pending prerequisite is another incoming edge. Completed prerequisites are already satisfied. A pending prerequisite of an already applied effect is contradictory. Reject missing prerequisites, self-dependencies and cycles in remaining work. Previously completed history is trusted, without reconstructing its historical execution order.
5. Schedule the ready set as one deterministic wave in sorted ID order. Remove its outgoing edges and repeat. Stop when nothing else is ready. Remaining nodes include the cycle and any work waiting on it. The plan reports up to ten examples. Complexity is O(N log N + E) including deterministic sorting, with O(N + E) memory for N events and E edges.

The modeled duration is startup plus wave count times a conservative per-wave allowance, assuming one independent lane per partition. A full skip needs one explicit empty operator checkpoint. Time to restore is measured from fence to observation, using whole seconds rounded conservatively by adding one clock tick. The receipt uses the greater of modeled and observed duration. The RPO is a supplied watermark measurement checked before and after the simulated run. Neither metric establishes production performance. When the outage predates the fence, subtract elapsed outage time from the supplied recovery budget.

| Rule | Weight | Required action |
|---|---:|---|
| R1 | 45 | Re-export misaligned records or fingerprints |
| R2 | 45 | Resolve an impossible interval or extend proven guard coverage |
| R3 | 35 | Reconcile prerequisites and ordering |
| R4 | 40 | Recheck deadlines, lag, current authority, journal or readback |
| R5 | 55 | Replace missing, incomplete or unknown evidence |

Weights add up to a maximum of 100. Every rule is independently blocking. No reset CSV is exported for a blocked plan. A passing plan is pending human review. [Plan schema](plan-v1.schema.json) describes the report before adding the reference and target digest.

## API

The [reference client](../harbor/service.py) sends JSON to three POST routes. `/v1/challenge` takes tenant, actor, operation and the SHA-256 of canonical payload bytes. Sign the literal `offset-harbor/v1/` followed by the entire canonical challenge with Ed25519. `/v1/exchange` accepts that challenge and the hex signature within 30 seconds. `/v1/call` accepts intent, ticket and the original payload within 45 seconds. Each ticket is single-use. The client pins the installation generation. Signatures bind the exact command. Duplicate JSON fields, queries and browser origins are rejected.

Canonical JSON uses Python sorted object keys, ASCII escapes, no non-finite values and separators `,` and `:` without whitespace. Compute the review reference as SHA-256 of canonical `[tenant,audience,packet]`. The fence target is the digest of the packet's partitions array. Recreate both independently from fresh files before signing. Review and fencing expire 30 minutes after submission.

| Role | Operation | JSON request and outcome |
|---|---|---|
| planner | submit | Complete packet. Returns a reference and bounds, or refusal |
| reviewer | approve | Reference. Authorizes that immutable rehearsal |
| witness | fence | Reference, epoch, target digest and true values for inactive and source_fenced |
| operator | advance | Reference and zero-based wave. Applies one complete wave atomically. A retry has no new effect |
| witness | attest | [Observation](observation-v1.schema.json). Requires matching end positions, complete ledger, acceptable lag and exclusivity |
| reviewer | rollback | Reference. Allowed only before any new simulated effect and before completion |
| reviewer | isolate | Reference. Freezes an uncertain attempt, including after a partial replay |
| reviewer | resume | Reference and independently recomputed successor hash. Requires a new packet, higher epoch and new approval |
| reader or other workflow role | status | Empty object. Returns state, epoch, wave and new-effect count for the scope |
| admin | audit, revoke | Optional integer after for up to 100 tenant events, or actor to disable a different identity |

A participant's revocation prevents further execution using that approval. Isolation remains possible. HTTP 400, 403 and 503 signal malformed requests, refusal and unavailability. Check `decision` even on HTTP 200. The CLI exits 1 for a blocked decision or failed receipt verification and 2 for input or transport errors. Receipts are historical evidence. A successful verification can never transfer ownership of a live cluster.
