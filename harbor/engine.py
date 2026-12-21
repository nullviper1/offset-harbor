"""Bounded target log, business-effect barriers and dependency scheduling."""

import hashlib
import json
from collections import defaultdict
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

type Json = dict[str, Any]
type Code = Annotated[str, Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,95}$")]
type Hash = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
type Nat = Annotated[int, Field(ge=0, le=2**53 - 1)]
type Positive = Annotated[int, Field(ge=1, le=2**53 - 1)]
type Part = Annotated[int, Field(ge=0, le=511)]
LIMIT = 16000


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class Event(Strict):
    offset: Nat
    effect: Code
    fingerprint: Hash
    state: Literal["applied", "pending", "unknown"]
    guard_ms: Nat | None
    after: list[Code] = Field(max_length=8)


class Partition(Strict):
    partition: Part
    start: Nat
    end: Nat
    checkpoint: Nat
    lag_ms: Nat | None
    source_hash: Hash
    events: list[Event] = Field(max_length=LIMIT)


class Packet(Strict):
    schema_id: Literal["offset-harbor/v1"]
    group: Code
    topic: Code
    epoch: Positive
    complete: bool
    partition_count: int = Field(ge=1, le=512)
    rto_ms: int = Field(ge=1, le=86400000)
    rpo_ms: Nat
    startup_ms: Nat
    step_ms: Positive
    partitions: list[Partition] = Field(min_length=1, max_length=512)

    @model_validator(mode="after")
    def bounded(self) -> "Packet":
        if sum(len(p.events) for p in self.partitions) > LIMIT:
            raise ValueError("window limit")
        return self


class Position(Strict):
    partition: Part
    offset: Nat


class PlanStep(Strict):
    partition: Part
    lower: Nat
    upper: Nat
    checkpoint: Nat
    selected: Nat | None
    replay: int
    conflict: Code | None


class Report(Strict):
    decision: Literal["blocked", "pending"]
    rules: list[str]
    risk: int
    reasons: list[dict[str, Any]]
    positions: list[PlanStep]
    schedule: list[list[Code]]
    pending: int
    duration_ms: int
    lag_ms: Nat | None
    cycle_or_waiting: list[Code]
    expected: Hash


def canonical(value: object) -> bytes:
    return json.dumps(
        value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode()


def digest(value: object) -> str:
    return hashlib.sha256(canonical(value)).hexdigest()


def alignment(part: int, events: list[Event]) -> str:
    return digest([part, [[e.effect, e.fingerprint] for e in events]])


def reference(tenant: str, audience: str, p: Packet) -> str:
    return digest([tenant, audience, p.model_dump()])


RULES = {
    "R1": (45, "Verify contiguous offsets and ordered source fingerprints. Re-export both logs."),
    "R2": (
        45,
        "No restart suffix protects every effect. Restore deduplication coverage or reconcile manually.",
    ),
    "R3": (35, "Resolve missing, circular or inconsistent prerequisites before replay."),
    "R4": (40, "Review the recovery budget, fencing epoch or observed state."),
    "R5": (55, "Missing evidence. Supply a complete bounded ledger and watermarks."),
}


def summary(rules: set[str]) -> Json:
    return {
        "risk": min(100, sum(RULES[k][0] for k in rules)),
        "rules": sorted(rules),
        "reasons": [{"id": k, "weight": RULES[k][0], "action": RULES[k][1]} for k in sorted(rules)],
    }


def ends(p: Packet) -> list[Position]:
    return [
        Position(partition=a.partition, offset=a.end)
        for a in sorted(p.partitions, key=lambda a: a.partition)
    ]


def ledger_hash(entries: list[tuple[str, str]]) -> str:
    return digest(sorted(entries))


def analyze(p: Packet) -> Report:
    rules = set()
    index: dict[str, Event] = {}
    positions = []
    selected: list[list[Event]] = []
    if (
        not p.complete
        or {x.partition for x in p.partitions} != set(range(p.partition_count))
        or len(p.partitions) != p.partition_count
    ):
        rules.add("R5")
    lag = (
        None
        if any(x.lag_ms is None for x in p.partitions)
        else max(x.lag_ms or 0 for x in p.partitions)
    )
    if lag is None:
        rules.add("R5")
    elif lag > p.rpo_ms:
        rules.add("R4")
    for a in sorted(p.partitions, key=lambda x: x.partition):
        if a.end != a.start + len(a.events) or a.source_hash != alignment(a.partition, a.events):
            rules.add("R1")
        low, high = a.start, a.end
        barrier = None
        first = len(a.events)
        for i, e in enumerate(a.events):
            if e.offset != a.start + i or e.effect in index:
                rules.add("R1")
            index[e.effect] = e
            if e.state == "unknown" or (e.state == "pending" and e.guard_ms is not None):
                rules.add("R5")
            if e.state == "pending" and i < first:
                first = i
                high = e.offset
            if e.state == "applied" and (e.guard_ms is None or e.guard_ms <= p.rto_ms):
                low = max(low, min(2**53 - 1, e.offset + 1))
                barrier = e.effect
        if low > high:
            rules.add("R2")
        suffix = a.events[first:]
        selected.append(suffix)
        positions.append(
            PlanStep(
                partition=a.partition,
                lower=low,
                upper=high,
                checkpoint=a.checkpoint,
                selected=high if low <= high else None,
                replay=len(suffix),
                conflict=barrier if low > high else None,
            )
        )
    if not index:
        rules.add("R5")
    parents: dict[str, set[str]] = {e.effect: set() for s in selected for e in s}
    for e in index.values():
        for dep in e.after:
            prev = index.get(dep)
            if (
                prev is None
                or dep == e.effect
                or (e.state == "applied" and prev.state != "applied")
            ):
                rules.add("R3")
            elif prev.state == "pending" and e.effect in parents:
                parents[e.effect].add(dep)
    for s in selected:
        for prev_event, event in zip(s, s[1:], strict=False):
            parents[event.effect].add(prev_event.effect)
    next_ids: dict[str, list[str]] = defaultdict(list)
    for child, dependencies in parents.items():
        for parent in dependencies:
            next_ids[parent].append(child)
    ready = sorted(k for k, v in parents.items() if not v)
    waves = []
    while ready:
        waves.append(ready)
        later = []
        for k in ready:
            del parents[k]
            for nxt in next_ids[k]:
                parents[nxt].remove(k)
                if not parents[nxt]:
                    later.append(nxt)
        ready = sorted(later)
    if parents:
        rules.add("R3")
    duration = p.startup_ms + len(waves) * p.step_ms
    if duration > p.rto_ms:
        rules.add("R4")
    if rules:
        positions = [step.model_copy(update={"selected": None}) for step in positions]
    return Report(
        **summary(rules),
        decision="blocked" if rules else "pending",
        positions=positions,
        schedule=[] if rules else waves,
        pending=sum(e.state == "pending" for e in index.values()),
        duration_ms=duration,
        lag_ms=lag,
        cycle_or_waiting=sorted(parents)[:10],
        expected=ledger_hash([(e.effect, e.fingerprint) for e in index.values()]),
    )


def reset_csv(packet: Packet, report: Report) -> str:
    if report.decision != "pending" or report != analyze(packet):
        raise ValueError("unusable report")
    return "".join(f"{packet.topic},{s.partition},{s.selected}\n" for s in report.positions)


def sarif(report: Report) -> Json:
    return {
        "version": "2.1.0",
        "runs": [
            {
                "tool": {
                    "driver": {
                        "name": "offset-harbor",
                        "rules": [
                            {"id": k, "shortDescription": {"text": v[1]}} for k, v in RULES.items()
                        ],
                    }
                },
                "results": [
                    {
                        "ruleId": k,
                        "level": "error",
                        "message": {"text": RULES[k][1]},
                        "locations": [
                            {"physicalLocation": {"artifactLocation": {"uri": "control.json"}}}
                        ],
                    }
                    for k in report.rules
                ],
            }
        ],
    }
