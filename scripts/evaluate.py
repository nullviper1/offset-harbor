"""Exhaustively replay each real session against synthetic effect-ledger snapshots."""

import argparse
import csv
import hashlib
import io
import json
import math
import platform
import sys
import time
import zipfile
from collections import Counter, defaultdict
from pathlib import Path

import httpx

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from harbor.engine import Event, Json, Packet, Partition, alignment, analyze, digest

URL = "https://archive.ics.uci.edu/static/public/553/clickstream+data+for+online+shopping.zip"
SHA = "de43f67460aeb49fd879cb7db3d7d654a5f83e8d6ec466820573ef8a6255a7c6"


def sessions(raw: bytes) -> dict[int, list[tuple[int, str]]]:
    if hashlib.sha256(raw).hexdigest() != SHA:
        raise ValueError("archive digest changed")
    out: dict[int, list[tuple[int, str]]] = defaultdict(list)
    with (
        zipfile.ZipFile(io.BytesIO(raw)) as z,
        io.TextIOWrapper(z.open("e-shop clothing 2008.csv")) as f,
    ):
        for row in csv.DictReader(f, delimiter=";"):
            out[int(row["session ID"])].append((int(row["order"]), row["page 2 (clothing model)"]))
    for seq in out.values():
        if [i for i, _ in seq] != list(range(1, len(seq) + 1)):
            raise ValueError("sequence drift")
    return out


def scenario(sid: int, seq: list[tuple[int, str]]) -> tuple[Packet, str]:
    n = len(seq)
    pivot = n // 2
    profile = ("aligned", "stale", "ahead", "protected_hole", "expired_hole")[sid % 5]
    checkpoint = max(0, min(n, pivot + {"stale": -1, "ahead": 1}.get(profile, 0)))
    rows = []
    for i, (order, product) in enumerate(seq):
        later = profile.endswith("hole") and i == pivot + 1
        applied = i < pivot or later
        rows.append(
            Event(
                offset=i,
                effect=f"v{order}",
                fingerprint=digest([sid, order, product]),
                state="applied" if applied else "pending",
                guard_ms=(15000 if later and profile == "protected_hole" else 0)
                if applied
                else None,
                after=[],
            )
        )
    a = Partition(
        partition=0,
        start=0,
        end=n,
        checkpoint=checkpoint,
        lag_ms=0,
        source_hash=alignment(0, rows),
        events=rows,
    )
    return Packet(
        schema_id="offset-harbor/v1",
        topic="visits",
        group="projection",
        epoch=1,
        complete=True,
        partition_count=1,
        rto_ms=10000,
        rpo_ms=0,
        startup_ms=100,
        step_ms=10,
        partitions=[a],
    ), profile


def enumerate_safe(p: Packet) -> set[int]:
    # Deliberately simulate every possible start, without computing interval bounds.
    events = p.partitions[0].events
    target = {e.effect for e in events}
    done = {e.effect for e in events if e.state == "applied"}
    valid = set()
    for start in range(len(events) + 1):
        ledger = done.copy()
        for e in events[start:]:
            if e.effect in ledger and (e.guard_ms or 0) <= p.rto_ms:
                break
            ledger.add(e.effect)
        else:
            if ledger == target:
                valid.add(start)
    return valid


def scores(c: Counter[str]) -> Json:
    tp, fp, fn, tn = (c[k] for k in ("tp", "fp", "fn", "tn"))

    def ratio(x: int, y: int) -> float:
        return round(x / y, 8) if y else 0.0

    return {
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "precision": ratio(tp, tp + fp),
        "recall": ratio(tp, tp + fn),
        "f1": ratio(2 * tp, 2 * tp + fp + fn),
        "fpr": ratio(fp, fp + tn),
    }


def dist(seq: list[int]) -> Json:
    ordered = sorted(seq)
    return {
        "n": len(seq),
        **{
            f"p{x}_ms": round(ordered[math.ceil(len(seq) * x / 100) - 1] / 1_000_000, 6)
            for x in (50, 95, 99)
        },
    }


def replay(data: dict[int, list[tuple[int, str]]]) -> Json:
    counts = Counter[str]()
    profiles = Counter[str]()
    scores_by = defaultdict[str, Counter[str]](Counter)
    risky = Counter[str]()
    times: list[int] = []
    baseline: list[int] = []
    exhaustive: list[int] = []
    for sid, seq in sorted(data.items()):
        p, kind = scenario(sid, seq)
        profiles[kind] += 1
        a = p.partitions[0]
        t = time.perf_counter_ns()
        valid = enumerate_safe(p)
        exhaustive.append(time.perf_counter_ns() - t)
        t = time.perf_counter_ns()
        candidate = next((e.offset for e in a.events if e.state == "pending"), a.end)
        baseline.append(time.perf_counter_ns() - t)
        t = time.perf_counter_ns()
        result = analyze(p)
        times.append(time.perf_counter_ns() - t)
        chosen = result.positions[0].selected
        counts.update(
            {
                "sessions": 1,
                "events": len(seq),
                "revisited_products": len(seq) - len({product for _, product in seq}),
                "safe_restart_exists": int(bool(valid)),
                "candidate_starts": a.end + 1,
                "unique_cut": int(len(valid) == 1),
                "no_safe_cut": int(not valid),
                "repaired_checkpoints": int(chosen in valid and a.checkpoint not in valid),
            }
        )
        for label, start in (
            ("checkpoint", a.checkpoint),
            ("earliest", 0),
            ("first_pending", candidate),
            ("planned", chosen),
        ):
            blocked = start is None
            bad_reference = a.checkpoint not in valid
            # The positive label is an unsafe original checkpoint, repaired or withheld.
            changed = blocked or start != a.checkpoint
            scores_by[label][
                "tp"
                if changed and bad_reference
                else "fp"
                if changed
                else "fn"
                if bad_reference
                else "tn"
            ] += 1
            risky[label + "_unsafe_starts"] += int(not blocked and start not in valid)
            risky[label + "_avoidable_holds"] += int(blocked and bool(valid))
    return {
        "source_sha256": SHA,
        "population": dict(counts),
        "profiles": dict(profiles),
        "unsafe_checkpoint_detection": {k: scores(v) for k, v in scores_by.items()},
        "outcomes": dict(risky),
        "timing": {
            "plan": dist(times),
            "first_pending": dist(baseline),
            "oracle": dist(exhaustive),
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("archive", type=Path)
    parser.add_argument("--fetch", action="store_true")
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    if args.fetch and not args.archive.exists():
        response = httpx.get(URL, timeout=120, follow_redirects=True)
        response.raise_for_status()
        if hashlib.sha256(response.content).hexdigest() != SHA:
            raise ValueError("source hash mismatch")
        args.archive.parent.mkdir(parents=True, exist_ok=True)
        with args.archive.open("xb") as stream:
            stream.write(response.content)
    start = time.perf_counter()
    report = replay(sessions(args.archive.read_bytes()))
    report["timing"].update(
        {
            "python": platform.python_version(),
            "os": platform.system(),
            "total_s": round(time.perf_counter() - start, 3),
        }
    )
    text = json.dumps(report, indent=2, sort_keys=True)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(text + "\n", "utf8")
    print(text)


if __name__ == "__main__":
    main()
