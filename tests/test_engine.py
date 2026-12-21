import json
import sys
from itertools import product
from pathlib import Path

import pytest

from harbor import cli
from harbor.commands import collect, example, export
from harbor.engine import Event, Json, Packet, alignment, analyze, digest, reset_csv
from scripts.evaluate import enumerate_safe, sessions
from scripts.verify import classify, main

CASES = json.loads(Path("fixtures/benchmark_data.json").read_bytes())


@pytest.mark.parametrize("case", CASES, ids=[c["case"] for c in CASES])
def test_fixtures(case: Json) -> None:
    assert classify(case["record"]) == case["expected"]


def test_all_small_ledgers() -> None:
    p = example()
    for statuses in product("upg", repeat=5):
        events = [
            Event(
                offset=i,
                effect=f"x{i}",
                fingerprint=digest(i),
                state="pending" if status == "p" else "applied",
                guard_ms={"u": None, "p": None, "g": 90001}[status],
                after=[],
            )
            for i, status in enumerate(statuses)
        ]
        a = p.partitions[0].model_copy(
            update={"events": events, "end": len(events), "source_hash": alignment(0, events)}
        )
        packet = p.model_copy(update={"partitions": [a], "partition_count": 1})
        valid = enumerate_safe(packet)
        plan = analyze(packet)
        b = plan.positions[0]
        assert set(range(b.lower, b.upper + 1)) == valid
        assert b.selected == (max(valid) if valid else None)


def test_dag_and_competing_bounds(tmp_path: Path) -> None:
    p = collect(Path("fixtures/before"))
    assert p == example()
    report = analyze(p)
    assert report.schedule == [["reserve"], ["dispatch", "prior"], ["notify"]]
    assert report.duration_ms == 2250 and report.pending == 3
    assert reset_csv(p, report) == "checkout,0,1\ncheckout,1,1\n"
    blocked = export(example(90000), "north", "staff", tmp_path / "out")
    assert blocked.positions[0].conflict == "prior"
    assert not (tmp_path / "out" / "reset.csv").exists()
    with pytest.raises(ValueError):
        reset_csv(p, blocked)


def test_large_bounded_lane_and_cycle() -> None:
    p = example()
    events = [
        Event(
            offset=i,
            effect=f"k{i}",
            fingerprint=digest(i),
            state="pending",
            guard_ms=None,
            after=[],
        )
        for i in range(16000)
    ]
    a = p.partitions[0].model_copy(
        update={"events": events, "source_hash": alignment(0, events), "end": 16000}
    )
    trial = p.model_copy(update={"partitions": [a], "step_ms": 1, "partition_count": 1})
    assert len(analyze(trial).schedule) == 16000
    events[0] = events[0].model_copy(update={"after": ["k15999"]})
    assert analyze(trial).rules == ["R3"]
    with pytest.raises(ValueError):
        Packet.model_validate(
            {**trial.model_dump(), "partitions": [a.model_dump(), a.model_dump()]}
        )


def test_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def run(*args: str) -> str:
        monkeypatch.setattr(sys, "argv", ["offset-harbor", *args])
        cli.main()
        return capsys.readouterr().out

    assert "expired | blocked" in run("demo")
    assert json.loads(run("pack", "fixtures/before")) == example().model_dump()
    ref = json.loads(run("plan", "fixtures/before", "north", "staff", str(tmp_path / "plan")))[
        "reference"
    ]
    seen = json.loads(
        run(
            "observe",
            "fixtures/before/readback.csv",
            "fixtures/before/positions.json",
            ref,
            "250",
            "--exclusive",
        )
    )
    assert seen["ledger"] == analyze(example()).expected
    db = str(tmp_path / "app.db")
    gen = run("init", db)
    assert gen == run("info", db)
    assert len(run("pin", db).strip()) == 64
    backup = str(tmp_path / "backup")
    run("backup", db, backup)
    assert run("restore", str(tmp_path / "new.db"), backup) != gen


def test_incompatible_file_and_benchmark(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "argv", ["verify"])
    main()
    with pytest.raises(ValueError, match="digest"):
        sessions(b"bad archive")
    for path in Path("fixtures/before").iterdir():
        (tmp_path / path.name).write_bytes(path.read_bytes())
    (tmp_path / "checkpoints.csv").write_text("checkout,0,1\ncheckout,0,2\n")
    with pytest.raises(ValueError, match="checkpoint"):
        collect(tmp_path)
    (tmp_path / "checkpoints.csv").write_text("checkout,0,1\ncheckout,1,2\n")
    (tmp_path / "ledger.ndjson").write_text('{"partition":0,"partition":1}\n')
    with pytest.raises(ValueError, match="duplicate"):
        collect(tmp_path)
