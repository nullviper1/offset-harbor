"""Local file exchanges, deterministic operator reports and offline receipt checks."""

from __future__ import annotations

import argparse
import csv
import html
import json
from pathlib import Path
from typing import Any

from .engine import (
    LIMIT,
    Event,
    Json,
    Packet,
    Partition,
    Report,
    alignment,
    analyze,
    canonical,
    digest,
    ledger_hash,
    reference,
    reset_csv,
    sarif,
)
from .migrations import upgrade
from .proof import Context, Observation, Receipt, verify
from .service import unique_pairs


def read(path: Path) -> Json:
    if path.stat().st_size > 16_000_000:
        raise ValueError("input too large")
    data = json.loads(path.read_bytes().decode(), object_pairs_hook=unique_pairs)
    if not isinstance(data, dict):
        raise ValueError("object required")
    return data


def collect(root: Path) -> Packet:
    ctrl = read(root / "control.json")
    if "partitions" not in ctrl:
        raise ValueError("missing partition manifest")
    parts = ctrl["partitions"]
    if not isinstance(parts, list) or len(parts) > 512:
        raise ValueError("invalid manifest")
    by_id: dict[int, Json] = {}
    for part in parts:
        i = part["partition"]
        if type(i) is not int or i in by_id or "events" in part or "checkpoint" in part:
            raise ValueError("invalid partition")
        part["events"] = []
        by_id[i] = part
    for name in ("checkpoints.csv", "ledger.ndjson"):
        if (root / name).stat().st_size > 16_000_000:
            raise ValueError("reduce window")
    with (root / "checkpoints.csv").open(encoding="utf-8-sig", newline="") as f:
        for topic, part_no, offset in csv.reader(f, strict=True):
            info = by_id[int(part_no)]
            if (
                topic != ctrl["topic"]
                or "checkpoint" in info
                or not offset.isascii()
                or not offset.isdecimal()
            ):
                raise ValueError("checkpoint mismatch")
            info["checkpoint"] = int(offset)
    with (root / "ledger.ndjson").open(encoding="utf8") as f:
        for n, line in enumerate(f, 1):
            obj = json.loads(line, object_pairs_hook=unique_pairs)
            if not isinstance(obj, dict) or type(obj.get("partition")) is not int or n > LIMIT:
                raise ValueError("invalid ledger")
            by_id[obj.pop("partition")]["events"].append(obj)
    packet = Packet.model_validate(ctrl)
    if len(canonical(packet.model_dump())) > 16_000_000:
        raise ValueError("reduce envelope")
    return packet


def observed(
    path: Path, positions: Path, reference_id: str, lag_ms: int, exclusive: bool
) -> Observation:
    entries = []
    if path.stat().st_size > 5_000_000:
        raise ValueError("readback too large")
    with path.open(encoding="utf-8-sig", newline="") as f:
        for key, value in csv.reader(f, strict=True):
            entries.append((key, value))
            if len(entries) > LIMIT:
                raise ValueError("readback limit")
    return Observation(
        reference=reference_id,
        ledger=ledger_hash(entries),
        positions=read(positions)["positions"],
        lag_ms=lag_ms,
        exclusive=exclusive,
    )


def screen(report: Report, ref: str) -> str:
    rows = "".join(
        f"<tr><th scope='row'>{s.partition}</th><td>{s.checkpoint}</td><td>{s.lower}</td><td>{s.upper}</td><td>{s.selected if s.selected is not None else 'Hold'}</td></tr>"
        for s in report.positions
    )
    reasons = "".join(f"<li>{r['id']} · {html.escape(r['action'])}</li>" for r in report.reasons)
    title = "Hold recovery" if report.decision == "blocked" else "Ready for review"
    return f"""<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'">
<title>Offset Harbor | Restart plan</title>
<style>body{{background:#101010;color:#f6f6f6;margin:3rem auto;padding:0 1rem;max-width:46rem;font:1.05rem/1.6 system-ui}}
h1{{font-size:2.5rem;line-height:1.1}}header,caption,code{{font-family:monospace;color:#ddd}}
code{{overflow-wrap:anywhere}}table{{width:100%;font-variant-numeric:tabular-nums;border-collapse:collapse}}
caption{{text-align:left}}td,th{{padding:.6rem .35rem;text-align:right;border-bottom:1px solid #737373}}th:first-child{{text-align:left}}
section{{overflow-x:auto}}@media print{{body,header,caption,code{{color:black;background:white}}}}</style>
<header>OFFSET HARBOR / DRILL PLAN</header><main><h1>{title}</h1>
<p>{report.pending:,} pending effects · {len(report.schedule)} waves · risk {report.risk}/100</p>
<p>Modeled duration {report.duration_ms:,} ms. Watermark lag {report.lag_ms if report.lag_ms is not None else "unknown"} ms.</p>
<section tabindex="0" aria-label="Partition bounds"><table><caption>Next offset by partition</caption>
<thead><tr><th scope="col">Partition</th><th scope="col">Saved</th><th scope="col">Min</th><th scope="col">Max</th><th scope="col">Plan</th></tr></thead>
<tbody>{rows}</tbody></table></section>
<h2>Next action</h2><ul>{reasons or "<li>Confirm the reference and witness exclusive ownership before simulation.</li>"}</ul>
<p>A minimum above the maximum means no safe suffix exists. This is rehearsal evidence only.</p>
<code>{ref}</code></main></html>"""


def export(packet: Packet, tenant: str, audience: str, out: Path) -> Report:
    ref = reference(tenant, audience, packet)
    plan = analyze(packet)
    out.mkdir(parents=True, exist_ok=False)
    for name, data in (
        (
            "plan.json",
            {
                "reference": ref,
                "target": digest([a.model_dump() for a in packet.partitions]),
                **plan.model_dump(),
            },
        ),
        ("review.sarif", sarif(plan)),
    ):
        (out / name).write_text(json.dumps(data, indent=2) + "\n", "utf8", newline="\n")
    (out / "review.html").write_text(screen(plan, ref), "utf8", newline="\n")
    if plan.decision == "pending":
        (out / "reset.csv").write_text(reset_csv(packet, plan), "utf8", newline="\n")
    return plan


def example(guard: int = 120000) -> Packet:
    def part(number: int, checkpoint: int, items: list[tuple[str, bool, list[str]]]) -> Partition:
        events = [
            Event(
                offset=i,
                effect=k,
                fingerprint=digest(k),
                state="applied" if done else "pending",
                guard_ms=(guard if k == "prior" else 0) if done else None,
                after=deps,
            )
            for i, (k, done, deps) in enumerate(items)
        ]
        return Partition(
            partition=number,
            start=0,
            end=len(events),
            checkpoint=checkpoint,
            lag_ms=250,
            source_hash=alignment(number, events),
            events=events,
        )

    return Packet(
        schema_id="offset-harbor/v1",
        topic="checkout",
        group="orders",
        epoch=17,
        complete=True,
        partition_count=2,
        rto_ms=90000,
        rpo_ms=500,
        startup_ms=1500,
        step_ms=250,
        partitions=[
            part(0, 0, [("placed", True, []), ("reserve", False, ["placed"]), ("prior", True, [])]),
            part(
                1,
                2,
                [
                    ("customer", True, []),
                    ("dispatch", False, ["reserve"]),
                    ("notify", False, ["dispatch"]),
                ],
            ),
        ],
    )


def demo() -> None:
    for label, guard in (("covered", 120000), ("expired", 90000)):
        p = example(guard)
        r = analyze(p)
        print(
            f"{label} | {r.decision} | rules {','.join(r.rules) or 'none'} | waves {len(r.schedule)}"
        )
        for s in r.positions:
            print(
                f"  p{s.partition} checkpoint={s.checkpoint} interval=[{s.lower},{s.upper}] next={s.selected if s.selected is not None else 'hold'}"
            )


def configure(commands: argparse._SubParsersAction[Any]) -> None:
    for name in ("plan", "pack", "observe", "verify", "upgrade"):
        parser = commands.add_parser(name)
        parser.add_argument("input", type=Path)
        if name == "plan":
            parser.add_argument("tenant")
            parser.add_argument("audience")
            parser.add_argument("out", type=Path)
        elif name == "observe":
            parser.add_argument("positions", type=Path)
            parser.add_argument("reference")
            parser.add_argument("lag_ms", type=int)
            parser.add_argument("--exclusive", action="store_true")
        elif name == "upgrade":
            parser.add_argument("backup", type=Path)
        elif name == "verify":
            parser.add_argument("receipt", type=Path)
            parser.add_argument("context", type=Path)
            parser.add_argument("observation", type=Path)
            parser.add_argument("pin")


def execute(args: argparse.Namespace) -> None:
    if args.op == "upgrade":
        print(upgrade(args.input, args.backup))
    elif args.op == "observe":
        print(
            observed(
                args.input, args.positions, args.reference, args.lag_ms, args.exclusive
            ).model_dump_json()
        )
    elif args.op == "pack":
        print(canonical(collect(args.input).model_dump()).decode())
    elif args.op == "plan":
        p = collect(args.input)
        result = export(p, args.tenant, args.audience, args.out)
        print(
            json.dumps(
                {
                    "decision": result.decision,
                    "rules": result.rules,
                    "waves": len(result.schedule),
                    "reference": reference(args.tenant, args.audience, p),
                }
            )
        )
        if result.decision == "blocked":
            raise SystemExit(1)
    elif not verify(
        Receipt.model_validate(read(args.receipt)),
        args.pin,
        Context.model_validate(read(args.context)),
        collect(args.input),
        Observation.model_validate(read(args.observation)),
    ):
        raise SystemExit(1)
    else:
        print("Verified historical rehearsal against supplied context and observation.")
