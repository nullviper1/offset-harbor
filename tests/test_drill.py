from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from harbor.commands import example, observed
from harbor.engine import Json, Packet, digest, reference
from harbor.proof import Context, Receipt, verify
from harbor.service import Principal, Service, generate, make_app, open_db, provision
from tests.test_service import Session
from tests.test_service import session as session


@pytest.fixture
def team(session: Session) -> Session:
    for role in ("planner", "reviewer", "operator", "witness", "reader"):
        session.enroll(role, role)
    return session


def call(s: Session, actor: str, op: str, data: Json, status: int = 200) -> Json:
    return s.post("call", s.authorize(op, data, actor=actor), status)


def submit(s: Session, p: Packet) -> str:
    result = call(s, "planner", "submit", p.model_dump())
    ref = reference("north", "staff", p)
    assert result["decision"] == "pending" and ref == result["reference"]
    return ref


def approve(s: Session) -> str:
    ref = submit(s, example())
    assert call(s, "reviewer", "approve", {"reference": ref})["decision"] == "approved"
    return ref


def fence(s: Session) -> str:
    ref = approve(s)
    f = dict(
        reference=ref,
        target=digest([p.model_dump() for p in example().partitions]),
        epoch=17,
        source_fenced=True,
        inactive=True,
    )
    assert call(s, "witness", "fence", dict(f, inactive=False))["reason"] == "fence_mismatch"
    assert call(s, "witness", "fence", f)["decision"] == "fenced"
    return ref


def step(s: Session, ref: str, i: int, status: int = 200) -> Json:
    return call(s, "operator", "advance", {"reference": ref, "wave": i}, status)


def test_readback_and_receipt(team: Session) -> None:
    ref = fence(team)
    before = Path("fixtures/before")
    obs = observed(before / "readback.csv", before / "positions.json", ref, 250, True)

    def see(**change: object) -> Json:
        return call(team, "witness", "attest", dict(obs.model_dump(), **change))

    assert see()["decision"] == "blocked"
    assert step(team, ref, 1)["reason"] == "wave_out_of_order"
    for i in range(3):
        assert not step(team, ref, i)["retry"]
    assert call(team, "reader", "status", {})["new_effects"] == 3
    changes: Json
    for changes in ({"lag_ms": 501}, {"positions": []}, {"ledger": "f" * 64}, {"exclusive": False}):
        assert see(**changes)["reason"] == "readback_mismatch"
    team.clock.now += 4
    result = see()
    assert result == see()
    assert see(lag_ms=100)["reason"] == "observation_changed"
    receipt = Receipt.model_validate(result["receipt"])
    assert receipt.statement.duration_ms == 5000
    pin = team.store.signer.public_key().public_bytes_raw().hex()
    context = Context(
        tenant="north", audience="staff", generation=team.store.generation, reference=ref
    )
    assert verify(receipt, pin, context, example(), obs)
    assert not verify(receipt, pin, context.model_copy(update={"tenant": "other"}), example(), obs)
    assert not verify(receipt, "ff" * 32, context, example(), obs)
    assert not verify(receipt, pin, context, example(), obs.model_copy(update={"exclusive": False}))
    assert not verify(
        receipt.model_copy(update={"signature": "11" * 64}), pin, context, example(), obs
    )
    next_packet = example().model_copy(update={"epoch": 18})
    submit(team, next_packet)
    assert step(team, ref, 1)["reason"] == "not_current"


def test_concurrent_retry_and_transaction_failure(team: Session) -> None:
    ref = fence(team)
    with ThreadPoolExecutor(max_workers=3) as pool:
        outcomes = list(pool.map(lambda _: step(team, ref, 0), range(6)))
    assert sum(not r["retry"] for r in outcomes) == 1
    assert (
        call(team, "reviewer", "rollback", {"reference": ref})["reason"]
        == "forward_reconciliation_required"
    )
    with closing(open_db(team.store.path)) as db:
        db.execute(
            "CREATE TRIGGER outage BEFORE INSERT ON journal BEGIN SELECT RAISE(ABORT,'busy'); END;"
        )
    step(team, ref, 1, 503)
    status = call(team, "reader", "status", {})
    assert status["wave"] == 1 and status["new_effects"] == 1
    with closing(open_db(team.store.path)) as db:
        db.execute("DROP TRIGGER outage")
    assert step(team, ref, 1)["wave"] == 2


def test_rollback_and_new_epoch(team: Session) -> None:
    ref = fence(team)
    assert call(team, "planner", "submit", example().model_dump())["state"] == "fenced"
    successor = example().model_copy(update={"epoch": 18})
    assert call(team, "planner", "submit", successor.model_dump())["reason"] == "drill_active"
    assert call(team, "reviewer", "rollback", {"reference": ref})["decision"] == "rolled_back"
    assert step(team, ref, 0)["reason"] == "closed_epoch"
    submit(team, successor)
    assert (
        call(team, "planner", "submit", example().model_dump())["reason"]
        == "scope_or_epoch_changed"
    )


def test_revoked_reviewer_and_isolation(team: Session) -> None:
    ref = fence(team)
    call(team, "planner", "approve", {"reference": ref}, 403)
    call(team, "ops", "advance", {"reference": ref, "wave": 0}, 403)
    team.enroll("other", "operator", "south")
    intent = team.authorize("advance", {"reference": ref, "wave": 0}, actor="other", tenant="south")
    assert team.post("call", intent)["reason"] == "not_current"
    team.store.enroll(
        Principal(tenant="north", actor="wrong", role="reader", audience="other"),
        generate(team.root / "north-wrong.key"),
    )
    assert call(team, "wrong", "status", {})["state"] == "empty"
    q = team.authorize("advance", {"reference": ref, "wave": 0}, actor="operator")
    assert call(team, "ops", "revoke", {"actor": "reviewer"})["decision"] == "revoked"
    assert team.post("call", q)["reason"] == "revoked_participant"


def test_restore_recovery(team: Session) -> None:
    ref = fence(team)
    step(team, ref, 0)
    backup = team.root / "backup"
    backup.touch()
    with closing(open_db(team.store.path)) as src, closing(open_db(backup)) as dst:
        src.backup(dst)
    path = team.root / "replacement.db"
    assert provision(path, backup) != team.store.generation
    service = Service(path, team.clock)
    with TestClient(make_app(service)) as api:
        s = Session(api, team.clock, service, team.root)
        s.enroll("review2", "reviewer")
        s.enroll("submit2", "planner")
        assert call(s, "review2", "status", {})["state"] == "isolated"
        new = example().model_copy(update={"epoch": 18})
        assert call(s, "submit2", "submit", new.model_dump())["reason"] == "review_successor"
        target = reference("north", "staff", new)
        assert (
            call(s, "review2", "resume", {"reference": ref, "successor": target})["decision"]
            == "ok"
        )
        assert call(s, "submit2", "submit", new.model_dump())["reference"] == target
        assert call(s, "review2", "isolate", {"reference": target})["decision"] == "ok"
        assert call(s, "review2", "approve", {"reference": target})["reason"] == "isolated"


def test_drift_and_rejection(team: Session) -> None:
    assert call(team, "planner", "submit", {})["decision"] == "invalid"
    assert call(team, "planner", "submit", example(0).model_dump())["decision"] == "blocked"
    ref = fence(team)
    with closing(open_db(team.store.path)) as db:
        db.execute("DELETE FROM journal WHERE effect='placed'")
    assert step(team, ref, 0)["reason"] == "ledger_drift"


def test_review_expiry(team: Session) -> None:
    ref = submit(team, example())
    assert step(team, ref, 0)["reason"] == "fence_required"
    team.clock.now += 1800
    assert call(team, "reviewer", "approve", {"reference": ref})["reason"] == "review_expired"


def test_deadline(team: Session) -> None:
    ref = fence(team)
    team.clock.now += 89
    assert step(team, ref, 0)["decision"] == "advanced"
    team.clock.now += 1
    assert step(team, ref, 1)["reason"] == "deadline_exceeded"
