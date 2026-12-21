"""Serialized failover rehearsal. No production broker or payment connections."""

import json
import sqlite3

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from .engine import (
    Hash,
    Json,
    Packet,
    Strict,
    analyze,
    canonical,
    digest,
    ends,
    ledger_hash,
    reference,
    summary,
)
from .proof import Fence, Move, Observation, Ref, Statement, sign

ACCESS = {
    "submit": "planner",
    "approve": "reviewer",
    "fence": "witness",
    "advance": "operator",
    "attest": "witness",
    "rollback": "reviewer",
    "isolate": "reviewer",
    "resume": "reviewer",
    "status": "reader",
}
ROLES = {"admin", *ACCESS.values()}


class Resume(Ref):
    successor: Hash


def reset_after_restore(db: sqlite3.Connection) -> None:
    db.execute("UPDATE drills SET state='archived'")
    db.execute("UPDATE scopes SET frozen=1,anchor=NULL")


def hold(reason: str) -> Json:
    return {**summary({"R4"}), "decision": "blocked", "reason": reason}


def lookup(db: sqlite3.Connection, scope: tuple[str, str]) -> sqlite3.Row | None:
    row: sqlite3.Row | None = db.execute(
        """SELECT d.*,s.frozen,s.anchor FROM scopes s JOIN drills d ON s.ref=d.ref
        WHERE s.tenant=? AND s.audience=?""",
        scope,
    ).fetchone()
    return row


def stage(
    db: sqlite3.Connection,
    scope: tuple[str, str],
    actor: str,
    p: Packet,
    j: sqlite3.Row | None,
    now: int,
) -> Json:
    ref = reference(*scope, p)
    if j:
        if ref == j["ref"] and not j["frozen"]:
            return {"decision": "ok", "reference": ref, "state": j["state"]}
        old = Packet.model_validate_json(j["packet"])
        if p.epoch <= old.epoch or p.group != old.group or p.topic != old.topic:
            return hold("scope_or_epoch_changed")
        if j["frozen"]:
            if j["anchor"] != ref:
                return hold("review_successor")
        elif j["state"] not in {"rolled_back", "complete"}:
            return hold("drill_active")
    report = analyze(p)
    if report.decision == "blocked":
        return report.model_dump(exclude={"schedule"})
    db.execute(
        """INSERT INTO drills(ref,tenant,audience,epoch,creator,packet,opened,state)
        VALUES(?,?,?,?,?,?,?,'pending')""",
        (ref, *scope, p.epoch, actor, canonical(p.model_dump()), now),
    )
    db.execute("INSERT OR REPLACE INTO scopes VALUES(?,?,?,0,NULL)", (*scope, ref))
    db.executemany(
        "INSERT INTO journal VALUES(?,?,?,0)",
        (
            (ref, e.effect, e.fingerprint)
            for a in p.partitions
            for e in a.events
            if e.state == "applied"
        ),
    )
    return {**report.model_dump(exclude={"schedule"}), "reference": ref}


def dispatch(
    db: sqlite3.Connection,
    user: sqlite3.Row,
    op: str,
    data: Json,
    now: int,
    key: Ed25519PrivateKey,
    generation: str,
) -> Json:
    role, actor = user["role"], user["actor"]
    if op not in ACCESS or (role != ACCESS[op] and not (op == "status" and role != "admin")):
        return {"decision": "refused"}
    scope = user["tenant"], user["audience"]
    j = lookup(db, scope)
    if op == "submit":
        return stage(db, scope, actor, Packet.model_validate(data), j, now)
    if op == "status":
        Strict.model_validate(data)
        if not j:
            return {"decision": "ok", "state": "empty"}
        return {
            "decision": "ok",
            "reference": j["ref"],
            "epoch": j["epoch"],
            "state": "isolated" if j["frozen"] else j["state"],
            "wave": j["wave"],
            "fenced": j["fenced"],
            "new_effects": db.execute(
                "SELECT COUNT(*) FROM journal WHERE ref=? AND wave>0", (j["ref"],)
            ).fetchone()[0],
        }
    models: dict[str, type[Ref]] = {
        "fence": Fence,
        "advance": Move,
        "attest": Observation,
        "resume": Resume,
    }
    cmd = models.get(op, Ref).model_validate(data)
    ref = cmd.reference
    if not j or j["ref"] != ref:
        return hold("not_current")
    if isinstance(cmd, Resume):
        if not j["frozen"]:
            return hold("isolate_first")
        db.execute("UPDATE scopes SET anchor=? WHERE ref=?", (cmd.successor, ref))
        return {"decision": "ok", "reference": ref}
    if j["frozen"]:
        return hold("isolated")
    if op == "isolate":
        db.execute("UPDATE scopes SET frozen=1,anchor=NULL WHERE ref=?", (ref,))
        return {"decision": "ok", "reference": ref}
    state = j["state"]
    if op == "rollback":
        if (
            state in {"complete", "rolled_back"}
            or db.execute("SELECT 1 FROM journal WHERE ref=? AND wave>0", (ref,)).fetchone()
        ):
            return hold("forward_reconciliation_required")
        db.execute("UPDATE drills SET state='rolled_back' WHERE ref=?", (ref,))
        return {"decision": "rolled_back", "reference": ref}
    if state == "rolled_back":
        return hold("closed_epoch")
    for identity in (j["creator"], j["reviewer"], j["operator"], j["witness"]):
        if (
            identity
            and not db.execute(
                "SELECT 1 FROM identities WHERE tenant=? AND actor=? AND active=1",
                (scope[0], identity),
            ).fetchone()
        ):
            return hold("revoked_participant")
    if now >= j["opened"] + 1800 and j["fenced"] is None:
        return hold("review_expired")
    if op == "approve":
        if state != "pending":
            return hold("not_pending")
        db.execute("UPDATE drills SET reviewer=?, state='approved' WHERE ref=?", (actor, ref))
        return {"decision": "approved", "reference": ref}
    p = Packet.model_validate_json(j["packet"])
    plan = analyze(p)
    if reference(*scope, p) != ref or plan.decision != "pending":
        return hold("plan_changed")
    if isinstance(cmd, Fence):
        if not (
            state == "approved"
            and cmd.inactive
            and cmd.source_fenced
            and cmd.epoch == p.epoch
            and cmd.target == digest([a.model_dump() for a in p.partitions])
        ):
            return hold("fence_mismatch")
        db.execute(
            "UPDATE drills SET witness=?,fenced=?,state='fenced' WHERE ref=?", (actor, now, ref)
        )
        return {"decision": "fenced", "reference": ref}
    if j["fenced"] is None:
        return hold("fence_required")
    elapsed = (now - j["fenced"] + 1) * 1000
    if elapsed > p.rto_ms:
        return hold("deadline_exceeded")
    rows = {e.effect: e for a in p.partitions for e in a.events}
    expected = {k: (e.fingerprint, 0) for k, e in rows.items() if e.state == "applied"}
    for i, w in enumerate(plan.schedule[: j["wave"]], 1):
        for k in w:
            expected.setdefault(k, (rows[k].fingerprint, i))
    existing = {
        r[0]: (r[1], r[2])
        for r in db.execute("SELECT effect,fingerprint,wave FROM journal WHERE ref=?", (ref,))
    }
    if existing != expected:
        return hold("ledger_drift")
    if isinstance(cmd, Move):
        if j["operator"] and j["operator"] != actor:
            return hold("operator_changed")
        if cmd.wave < j["wave"]:
            return {"decision": "advanced", "reference": ref, "retry": True, "wave": j["wave"]}
        # An empty suffix still requires an explicit operator checkpoint.
        if cmd.wave != j["wave"] or cmd.wave >= max(1, len(plan.schedule)):
            return hold("wave_out_of_order")
        wave = plan.schedule[cmd.wave] if plan.schedule else []
        db.executemany(
            "INSERT INTO journal VALUES(?,?,?,?)",
            ((ref, k, rows[k].fingerprint, cmd.wave + 1) for k in wave if k not in existing),
        )
        db.execute(
            "UPDATE drills SET operator=?,wave=wave+1,state='replaying' WHERE ref=?", (actor, ref)
        )
        return {"decision": "advanced", "reference": ref, "retry": False, "wave": cmd.wave + 1}
    if (
        not isinstance(cmd, Observation)
        or j["witness"] != actor
        or j["wave"] != max(1, len(plan.schedule))
    ):
        return hold("incomplete_or_wrong_witness")
    if not (
        cmd.exclusive
        and cmd.positions == ends(p)
        and cmd.lag_ms <= p.rpo_ms
        and cmd.ledger == plan.expected == ledger_hash([(k, f) for k, (f, _) in existing.items()])
    ):
        return hold("readback_mismatch")
    if j["receipt"]:
        receipt = json.loads(j["receipt"])
        if receipt["statement"]["observed"] != digest(cmd.model_dump()):
            return hold("observation_changed")
    else:
        signed = Statement(
            kind="offset-harbor/drill/v1",
            reference=ref,
            generation=generation,
            tenant=scope[0],
            audience=scope[1],
            epoch=p.epoch,
            observed=digest(cmd.model_dump()),
            started=j["fenced"],
            completed=now,
            duration_ms=max(elapsed, plan.duration_ms),
            creator=j["creator"],
            reviewer=j["reviewer"],
            operator=j["operator"],
            witness=j["witness"],
        )
        receipt = sign(signed, key)
        db.execute(
            "UPDATE drills SET receipt=?,state='complete' WHERE ref=?", (canonical(receipt), ref)
        )
    return {"decision": "complete", "reference": ref, "receipt": receipt}
