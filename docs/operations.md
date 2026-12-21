# Operating a rehearsal

## Choose a deployment

**Offline review.** Start with the README's CLI on a customer-controlled workstation. Export opaque identifiers and keyed fingerprints to a private directory. The HTML is standalone and the CSV is a proposal for a dry run. Neither carries authority to reset a group.

**Managed team.** Use one trusted host, a single Compose service and separate client keys per role. Run enrollment locally through the host custodian. Keep the collector, external records and traffic switch under independent ownership. Avoid high request concurrency. SQLite serializes writes and each request checks the current generation and clock.

**Isolated enterprise pilot.** Use a dedicated encrypted host and separate volume per trust boundary, bind only loopback, deny outbound access to the service, retain the supplied read-only root, dropped capabilities, no-new-privileges and UID 10001. The reference Compose limits are 2 CPUs, 1 GiB RAM and 64 PIDs. Put the database, backups, operator exchange files and signing materials under the customer's access and residency controls. Use customer-approved administrative access and provide TLS, SSO, rate limits and audit export before any remote integration. This distribution includes no public endpoint, hosted control plane, broker credentials or high-availability cluster.

## Verify a disposable deployment

Install the development environment as described in the README. The following is for a fresh test project only. Choose an unused loopback port. In PowerShell set `$env:COMPOSE_PROJECT_NAME="harbor-check-drill"` and `$env:APP_PORT="18796"`.

```sh
export COMPOSE_PROJECT_NAME=harbor-check-drill
export APP_PORT=18796
docker compose build
docker compose run --rm -T --no-deps api offset-harbor init /state/app.db
docker compose up -d --no-build --wait --wait-timeout 120
python -m scripts.smoke
python -m scripts.broker
docker compose down
```

The [service rehearsal](../scripts/smoke.py) creates temporary identities in one directory for demonstration only. It exercises the signed handoff, commits a wave, replaces the container, retries the wave, refuses rollback, rejects excessive measured lag and verifies a signed readback. It revokes one participant, requires a denial on the next protected action and restores a fresh generation. Repeating this test needs a new project name or a previously provisioned test instance with the initialization step skipped.

The [broker check](../scripts/broker.py) starts an official [Apache Kafka 4.2.2](https://kafka.apache.org/42/getting-started/quickstart/) image pinned by digest. It has no external network, published ports or host volumes. It uses synthetic records to exercise Kafka's [CSV reset interface](https://kafka.apache.org/44/operations/basic-kafka-operations/) on a fresh group. It never requests execution. It compares the broker's numeric result with both proposed offsets and stops the disposable broker. Reserve additional memory for this test. The consumer-group dry run reported the following locally.

```text
GROUP           TOPIC           PARTITION  NEW-OFFSET
orders          checkout        0          1
orders          checkout        1          1
```

## Client handoff

Use the README deployment outside the disposable project. Create one private key on each custodian's host and convey only its public hex through an authenticated channel. The first two commands after directory setup below represent separate responsibilities. Repeat enrollment with unique keys for the other roles in the [contract](contract.md).

```sh
umask 077
mkdir -p private
pub=$(offset-harbor keygen private/planner.key)
docker compose exec -T api offset-harbor enroll /state/app.db north intake planner staff "$pub"
generation=$(docker compose exec -T api offset-harbor info /state/app.db)
docker compose exec -T api offset-harbor pin /state/app.db
offset-harbor pack fixtures/before | offset-harbor call north intake submit private/planner.key "$generation"
```

The CLI defaults to 8796. Set `--port` on the call if the host port differs. Pin the generation and service public key independently of any receipt. The reviewer reproduces the reference from frozen files. The witness supplies the matching target digest only after confirming source fencing, guard coverage and target inactivity. The operator advances each zero-based wave once and can reissue a fresh signed command for the same wave after a lost response.

Collect a new external readback under the witness's custody. For the fixture the equivalent commands use the variables REF and PIN for the checked reference and public key. Store just the returned receipt object in the receipt file. The context contains tenant, audience, reference and generation taken independently from the enrollment and review.

```sh
offset-harbor observe fixtures/before/readback.csv fixtures/before/positions.json "$REF" 250 --exclusive > private/observed.json
offset-harbor verify fixtures/before private/receipt.json private/context.json private/observed.json "$PIN"
```

Pass only on exact postimage agreement, lag within budget and successful independent receipt verification. If a check fails before the first new effect, request rollback. After a new effect, isolate the attempt, reconcile real outcomes externally, have the reviewer approve the exact successor hash with resume and submit a new higher epoch. Never infer that an external side effect was undone. There is no automatic restart of live consumers.

Hand over the release hash, role register, source provenance, plan, exceptions, watermark evidence, observed end positions, receipt and audit interval. Capture baseline operator minutes and the reason a hold was necessary. Require the customer's recovery lead to authorize any live implementation separately.

## Monitoring and custody

Poll `GET /healthz` for HTTP 200. It tests transaction availability, generation and time monotonicity. Stop on repeated 503s, clock regression, contention or insufficient disk. Track per-operation decisions, holds, revocations and the time from fence to observation from the paginated administrator audit. Track wave and new-effect counts through status. Treat status as historical. Evidence stored locally is mutable by administrators. Forward audit events to customer-controlled append-only storage if required.

Rotate client keys by revoking the old principal and enrolling a new actor and key. Isolate affected work and reapprove on a successor. Rotating the service key follows the restore procedure. Retain an independent current epoch and registration record. Rehearsal data and audits persist until removed under the owner's retention policy.

## Backup and upgrade

1. Stop new work. Run `docker compose exec -T api offset-harbor backup /state/app.db /state/snapshot.db` with a fresh destination. Copy the closed database using `docker compose cp api:/state/snapshot.db ./private/snapshot.db`. Hash, encrypt and store it away from the host. The signer is separate. Test the recovery on another volume.
2. The current SQLite format is 2. Use `offset-harbor upgrade private/stage.db private/before.db` on a staged copy with the service stopped. The migration from the v1 test schema uses an integrity check, exclusive writer transaction and fresh backup. It archives prior drills, freezes scopes and clears tickets. Newer versions are rejected. The test suite injects a failing SQL statement and verifies both rollback and recovery from backup.
3. For a known-good backup in the volume stop the service. Run `docker compose run --rm -T --no-deps api offset-harbor restore /state/restored.db /state/snapshot.db`. Point `services.api.environment.APP_DB` to `/state/restored.db` in a reviewed Compose override and recreate. Verify health, fresh generation and key pin. All previous principals are inactive. Enroll fresh identities and reconcile the latest independent epoch before allowing a successor.
4. To roll back software, use the previous approved image and a compatible backup under its recovery procedure. Never downgrade the current file in place. An older backup cannot prove current external authority. Reject work until intervening epochs and all writes are accounted for.

## Patch and verify

Review dependency and workflow updates together. Pin the runtime and developer dependencies in `pyproject.toml`. Keep the build-system requirement identical to `requirements-build.in`. Regenerate all hashes in a clean environment.

```sh
uv pip compile pyproject.toml --python-version 3.12 --generate-hashes --universal -o requirements.txt
uv pip compile pyproject.toml --extra dev --python-version 3.12 --generate-hashes --universal -o requirements-dev.txt
uv pip compile requirements-build.in --python-version 3.12 --generate-hashes --universal -o requirements-build.txt
ruff check .
ruff format --check .
mypy --strict
bandit -q -r harbor scripts
python -m pytest --cov=harbor --cov-fail-under=80
python -m scripts.verify
```

Refresh both Dockerfile base digests and the broker test image independently against upstream releases. Review the pinned action commits, Docker image, lockfiles and Dependabot changes. Replace package and image version references together, rebuild with a fresh pull, run both drills and compare evidence and schemas. A breaking exchange change needs a new schema ID and version-specific verification path. Preserve old verification inputs and public pins.

To remove the installation run `docker compose down`. This preserves the named volume. Remove the particular volume, local images, keys, exports and backups only after customer handoff and retention approval. There is no automatic purge.
