"""Disposable signed handover across a real Compose restart. No external writes."""

import os
import secrets
import shutil
import subprocess  # nosec B404
import tempfile
from pathlib import Path
from typing import Any

import httpx

from harbor.commands import collect, observed
from harbor.engine import Json, digest, reference
from harbor.proof import Context, Receipt, verify
from harbor.service import Identity, client, generate


def compose(*args: str) -> str:
    executable = shutil.which("docker")
    if not executable:
        raise ValueError("Docker unavailable")
    command = [executable, "compose", *args]
    return subprocess.check_output(command, text=True, timeout=180).strip()  # nosec B603


def check(ok: bool) -> None:
    if not ok:
        raise RuntimeError("unexpected live decision")


def main() -> None:
    if not os.environ.get("COMPOSE_PROJECT_NAME", "").startswith("harbor-check-"):
        raise SystemExit("Use an isolated harbor-check- project")
    before = Path("fixtures/before")
    packet = collect(before)
    product = "shop"

    def local(op: str, *args: str) -> str:
        return compose("exec", "-T", "api", "offset-harbor", op, "/state/app.db", *args)

    generation = local("info")
    pin = local("pin")
    tenant = "test-" + secrets.token_hex(5)
    port = int(os.environ.get("APP_PORT", "8796"))
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)

        def call(who: str, op: str, **data: Any) -> Json:
            return client(
                port, Identity(tenant=tenant, actor=who), root / who, generation, op, data
            )

        for role in ("admin", "planner", "reviewer", "witness", "operator", "reader"):
            local("enroll", tenant, role, role, product, generate(root / role))
        bad = dict(packet.model_dump(), complete=False)
        check(call("planner", "submit", **bad)["decision"] == "blocked")
        pending = call("planner", "submit", **packet.model_dump())
        ref = reference(tenant, product, collect(before))
        check(pending["reference"] == ref)
        check(call("reviewer", "approve", reference=ref)["decision"] == "approved")
        target = digest([a.model_dump() for a in packet.partitions])
        check(
            call(
                "witness",
                "fence",
                reference=ref,
                epoch=packet.epoch,
                source_fenced=True,
                inactive=True,
                target=target,
            )["decision"]
            == "fenced"
        )
        check(not call("operator", "advance", reference=ref, wave=0)["retry"])
        compose("up", "-d", "--force-recreate", "--no-build", "--wait", "--wait-timeout", "120")
        check(call("reader", "status")["new_effects"] == 1)
        check(call("operator", "advance", reference=ref, wave=0)["retry"])
        check(
            call("reviewer", "rollback", reference=ref)["reason"]
            == "forward_reconciliation_required"
        )
        for n in (1, 2):
            check(call("operator", "advance", reference=ref, wave=n)["decision"] == "advanced")
        obs = observed(before / "readback.csv", before / "positions.json", ref, 250, True)
        check(
            call("witness", "attest", **dict(obs.model_dump(), lag_ms=501))["reason"]
            == "readback_mismatch"
        )
        result = call("witness", "attest", **obs.model_dump())
        receipt = Receipt.model_validate(result["receipt"])
        context = Context(tenant=tenant, audience=product, generation=generation, reference=ref)
        check(verify(receipt, pin, context, packet, obs))
        print("Measured conservative rehearsal duration in ms", receipt.statement.duration_ms)
        check(call("admin", "revoke", actor="operator")["decision"] == "revoked")
        check(call("witness", "attest", **obs.model_dump())["reason"] == "revoked_participant")
        try:
            call("operator", "status")
        except httpx.HTTPStatusError as error:
            check(error.response.status_code == 403)
        else:
            raise RuntimeError("revocation failed")
        check(call("reviewer", "isolate", reference=ref)["decision"] == "ok")
        check(bool(call("admin", "audit")["events"]))
        backup = "/state/" + tenant + ".backup"
        local("backup", backup)
        changed = compose(
            "exec", "-T", "api", "offset-harbor", "restore", "/state/" + tenant + ".db", backup
        )
        check(changed != generation)
        print(
            "Verified fence, durable wave, rollback refusal, readback, receipt, revocation and fresh generation."
        )


if __name__ == "__main__":
    main()
