"""Independent verification with caller-supplied generation, policy and readback."""

from typing import Literal

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
from pydantic import Field

from .engine import (
    Code,
    Hash,
    Json,
    Nat,
    Packet,
    Position,
    Strict,
    analyze,
    canonical,
    digest,
    ends,
    reference,
)


class Ref(Strict):
    reference: Hash


class Fence(Ref):
    epoch: Nat
    inactive: bool
    source_fenced: bool
    target: Hash


class Move(Ref):
    wave: Nat


class Observation(Ref):
    positions: list[Position] = Field(max_length=512)
    ledger: Hash
    lag_ms: Nat
    exclusive: bool


class Context(Ref):
    tenant: Code
    audience: Code
    generation: str = Field(pattern=r"^[A-Za-z0-9_-]{43}$")


class Statement(Context):
    kind: Literal["offset-harbor/drill/v1"]
    observed: Hash
    epoch: Nat
    started: Nat
    completed: Nat
    duration_ms: Nat
    creator: Code
    reviewer: Code
    operator: Code
    witness: Code


class Receipt(Strict):
    statement: Statement
    signature: str = Field(pattern=r"^[0-9a-f]{128}$")


def sign(s: Statement, key: Ed25519PrivateKey) -> Json:
    return Receipt(statement=s, signature=key.sign(canonical(s.model_dump())).hex()).model_dump()


def verify(r: Receipt, pin: str, c: Context, p: Packet, observed: Observation) -> bool:
    s = r.statement
    try:
        Ed25519PublicKey.from_public_bytes(bytes.fromhex(pin)).verify(
            bytes.fromhex(r.signature), canonical(s.model_dump())
        )
    except (InvalidSignature, ValueError):
        return False
    report = analyze(p)
    return (
        all(getattr(s, k) == v for k, v in c.model_dump().items())
        and c.reference == reference(c.tenant, c.audience, p) == observed.reference
        and s.observed == digest(observed.model_dump())
        and observed.exclusive
        and observed.positions == ends(p)
        and observed.ledger == report.expected
        and observed.lag_ms <= p.rpo_ms
        and s.epoch == p.epoch
        and report.decision == "pending"
        and len({s.creator, s.reviewer, s.operator, s.witness}) == 4
        and s.completed >= s.started
        and s.duration_ms == max(report.duration_ms, (s.completed - s.started + 1) * 1000)
        and s.duration_ms <= p.rto_ms
    )
