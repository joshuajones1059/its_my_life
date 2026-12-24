# Increment 1.4F — synthetic cloud integration candidate

Experimental branch, not deployment approval. Original local API, UI and collector
are unchanged. No provider calls occur on import. The new package has its own explicit synthetic service factory and is deliberately
not mounted on the local API. Use only an independently registered synthetic
source, never the genuine collector export.

## Run offline

From repository root in an isolated Python environment:

```sh
python -m pip install -r requirements-dev.txt
python -m pytest -q
```

Cloud-specific tests use actual pinned Firestore SDK protobuf RPCs on localhost
and a scripted HTTP transport for Drive and Storage. They do not prove Google
server transaction isolation, latency, actual permissions, or real uploads.
Baseline tests are included in the command.

## Implemented vertical slice

* Explicit, bounded run identity and matching cloud metadata identity; no ADC or
  static keys; distinct short-lived read-only Drive reader.
* Confirm durable CHECKING before reading exact source ID. Metadata / bytes /
  metadata; stable version and checksum; observed high water versus accepted.
* Strict baseline-engine validation (8 MiB, 60,000 rows), approved independently
  supplied baseline digest and complete opaque meter inventory. Raw identifiers
  are not serialized into normalized objects.
* Native transaction-bound reads and guarded single Commit, exact-state readback
  on ambiguous response; no blind retry of a write.
* Reserve the immutable name before create-only upload; reconcile the reserved
  name if acknowledgment is ambiguous; generation-bound readback and promotion;
  current/previous/active protected by the same durable state. Bounded one-page
  sweep with exact generation deletion; unknown names not deleted.

Same-version structurally trustworthy oversized metadata retains its size at the
observed high-water mark. A contradictory size on that version is a dispute, not
an opportunity to admit smaller content.

## Before any live experiment

Obtain explicit authorization for one consolidated run within the existing
isolated project. Independently verify current spend and the applicable review
threshold, gross limit and fresh cleanup deadline. No new project merely for
another gate. Identify the exact synthetic fixture, expected checksum and
complete independent meter inventory; confirm no genuine data or writer identity
is accessible. Confirm exact project, region, named isolated database, bucket,
runtime identity, reader and finite run permit; approve any enabling, creation,
grant or mint individually within that manifest. No permission broadening to
fix a failure. No credentials or private fixture identifiers in this repository.

The runtime requires the already existing run document serialized from State,
with matching epoch, source generation and file ID, zero serial/sequence and a
fresh Control. Bootstrap is a separate explicit administrator operation; the
runtime has no creation or recovery initializer. Use the exact named database
and dedicated bucket only; verify the actual IAM isolation before launching.
Runtime metadata is used for the runtime identity; a separate narrowly granted
reader token is minted only following the confirmed barrier. Do not share
genuine source, change its ACL or modify collector configuration/schedule.

The synthetic service now exposes the existing dashboard at `/cloud-private`.
Every request validates ES256 IAP signature, issuer, exact Cloud Run audience,
immutable owner subject, email and strict assertion timestamps. Unsigned identity
headers, local passwords and public fallback routes are not accepted. The day
request uses POST JSON so date/meter parameters do not enter the URL; explicit
origin/CSRF control protects all POST/PUT/DELETE. No cache headers are permitted.
A single in-instance operation lock prevents shared HTTP client/token races.
Browser concealment rejects delayed responses, clears before refresh/close and
on visibility/pagehide/lease expiry. Drafts are deliberately discarded when
private authority is revalidated; the interface warns about that. "Clear view"
does not terminate the Google IAP session. A single-tab synthetic test is not
a promise of instantaneous revocation in multiple tabs or of preventing OS
screenshots. Local /private API/UI remains unchanged in behavior.

Pin day documents are namespace/epoch-bound; expected generation includes delete
tombstones. Receipt is read before mutable day state on replay. A transaction
reads control, receipt and day, writes exact receipt and day with preconditions,
with one guarded Commit. Unknown outcomes use exact receipt inspection without
blind retry. Response disclosure requires current unchanged authority. Restored
control must never reauthorize on its archived lease; durable `lease_origin`
binds original media completion through transient retention. Older state records
that lack this exact schema fail closed; no production candidate has been deployed
(only ephemeral, torn-down synthetic feasibility trials have run).

`Dockerfile.feasibility` is an isolated, non-root, single-worker image candidate
with pinned base image digests (2026-12-22) and `tzdata==2026.2` included in
`requirements-cloud.txt` so `ZoneInfo("America/New_York")` resolves on slim
Linux with `--only-binary=:all:`. Builds use tracked files only, and the build
context allowlist pairs broad source-tree rules with explicit sensitive-file
pattern exclusions (`**/.env*`, `**/*.key`, `**/*.pem`, `**/*.p12`, `**/*.pfx`,
`**/*.sqlite*`, `**/*.db`, `**/*.db-*`, `**/*.csv`, `**/*.log`, caches, and test artifacts). The synthetic-only factory requires a
mounted exact 64-hex-character fixture key, explicit
run/project/service/region/audience binding, exact owner subject/email,
preinitialized state and immutable image. Remote Cloud Build under a dedicated
least-privilege build service account verified non-root `uid=10001`,
`ZoneInfo("America/New_York")`, and startup. See the runbook for the
consolidated plan and sanitized checkpoint.

`run_manifest.py` is a pure validation helper, not an authorization system or
provisioner. It supports both standard deployments (`database == service == permit.run`)
and explicit recovery deployments (`recovery_mode=True`, preserving the logical
`permit.run` document namespace while binding active `database == service == restore_database`,
a fresh `epoch != prior_epoch`, `prior_service == permit.run`, verified old-runtime
fencing, and required recovery ops; matched by `PULSE_DEPLOYMENT_MODE=recovery` in
`serve.py`). `telemetry.py` emits sanitized stderr JSON peak-RSS records
(`resource.getrusage(...).ru_maxrss` on Linux, random per-process ID, allowlisted
operation/outcome labels, elapsed ms — no IDs, tokens, notes, or CSV data) across
startup, refresh, day rendering, and pin mutations for F08. `recovery.py` constructs
an exact new locked state from independently verified old and copied bytes and reviewed
inventory; it never inherits authority. Separate administrator-only modules
(`admin_harness.py` for F06/F07 sweep and fault drills, and `admin_recovery.py` for
F10 copy-forward cache/day/tombstone migration, CAS `RECOVERY_LOCKED` installation,
and explicit reopen) are never mounted on `app.py` or `serve.py`. Native backup/restore,
independent admin identity, epoch reservation, old URL fencing, and reopening remain
explicitly administered operations.

## Observed 2026-12-22 synthetic trial status

Verified live against isolated Google Cloud resources (then torn down cleanly):
- Remote container build & self-check (`uid=10001`, `ZoneInfo("America/New_York")`).
- Live-Firestore bug caught and fixed: `store.py` and `pins.py` previously sent
  an explicit empty `'transaction': b''` oneof on non-transactional
  `get_document` calls, which live Firestore rejected with
  `400 Invalid transaction.`. Both now omit `'transaction'` when empty, and
  `tests/cloud_wire_fixture.py` enforces the same check offline.
- Cloud Run Direct IAP using a project-level custom External Web OAuth client
  (required when a consumer `@gmail.com` owner accesses an org-parented
  project), with unauthenticated `302` redirect denial and owner ES256 JWT
  verification into the container.
- Live Drive pre/media/post → immutable GCS cache object (`1.05 MiB`,
  `metageneration=1`, exact generation match) → Firestore transactional
  promotion (`AUTHORIZED` / `ACCEPTED` / `SUCCESS`), live `/cloud-private`
  day reads (`320–400 ms`), and live transactional pin writes with `APPLIED`
  receipts (`390–482 ms`, zero container errors).

- Interim billing check (2026-12-23, subject to normal reporting lag): `$0.06`
  gross MTD (`$0.05` prior Dec 14 Cloud Build + `$0.01` Dec 22 Run 1/Run 2 Cloud
  Run; `$0.15` monthly forecast vs `$3.00` ceiling / `$1.00` alert). F11 final
  lagged billing reconciliation remains open.

Merge vs. production authorization: merging this experimental branch covers only
the isolated synthetic candidate (local `/private` API/UI and collector remain
unchanged). Authorization to operate on genuine household data or deploy a
production candidate remains gated on the remaining empirical gates below:
F04 rclone continuity, F05 changed-content & reader-revocation denial drill,
F06 sweep & fault injection, F07 conflicting-generation / stale-authority /
ambiguous-commit fault drills, F08 resident memory (RSS) measurement, F09 iPhone
Safari portrait Wi-Fi/cellular & visibility/deadline lifecycle checks, F10
backup/restore drill, F11 final 24–48h lagged gross billing review, and F12
local genuine pin/key confirmation.

Official API references for the candidate:
- https://developers.google.com/workspace/drive/api/reference/rest/v3/files/get
- https://cloud.google.com/iam/docs/reference/credentials/rest/v1/projects.serviceAccounts/generateAccessToken
- https://cloud.google.com/firestore/docs/reference/rpc/google.firestore.v1
- https://cloud.google.com/storage/docs/request-preconditions
- https://cloud.google.com/run/docs/securing/service-identity
- https://cloud.google.com/iap/docs/signed-headers-howto
- https://cloud.google.com/run/docs/securing/identity-aware-proxy-cloud-run
- https://cloud.google.com/firestore/native/docs/backups
- https://cloud.google.com/firestore/native/docs/use-pitr
