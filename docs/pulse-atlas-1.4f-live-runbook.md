# One consolidated synthetic verification — approval required

This is a proposed runbook, not an authorization, deployment command or a
successful feasibility gate. Reuse the existing isolated project. Do not create
a new project or new OAuth client for each gate. The current collector, genuine
data, schedules, access and credentials remain untouched. No genuine export or
private pin/key state is used for this run.

## 1. Read-only preflight, then one owner decision

Use the exact current project ID/number and selected region from the existing
private checkpoint. Independently read current gross spend and alert status,
project state, billing link, IAP/OAuth settings, actual service/registry/database
and bucket inventories, identity inventory and exact synthetic Drive fixture
existence/ACL. Verify the current pricing/volume envelope including build/scanning,
secret versions, logs/egress, backup/storage soft-delete retention and API enablement.
Gross spending ceiling $3 and $1 alert review condition remain binding; billing
data can lag, so assess projected gross conservatively as well. No new action
until an explicitly approved run and fresh cleanup deadline. Original expired
deadline is historical, not extended by this runbook.

Register a unique run, exact named database + separate reserved restore database
in the SAME project, dedicated bucket, service, registry, runtime identity, reader,
single synthetic key secret and exact synthetic fixture ID and independent SHA256
and opaque meter inventory. Reuse any suitable isolated existing resource after
positive identification and recorded approval; create only missing approved items.
No wildcard grants, project-wide service-account token creator, or writer access.
Record original IAM/ACL/API state, create intent and returned immutable identity
before every mutation; reconcile ambiguous results by independent read, never
repeat creation or delete by name alone. No resources can be created by the app.

Provide one owner authorization covering the exact manifest, approved operations,
gross estimate and cleanup window. The finite runtime permit is at most one hour
per admitted service session, distinct from the independently approved overall
cleanup window. The pure Scope validator is a consistency check, not proof of
owner authorization or billing data. Require one reviewed explicit scope before
resource changes, including any temporary reader grants or synthetic fixtures.

## 2. Build and start

Build from the exact reviewed branch commit using only tracked files and
`Dockerfile.feasibility`; resolve and pin the two base image digests before build.
The candidate includes two dependency manifests; install wheels only, test the
image on a local Docker-capable machine or separately approved Cloud Build.
When using Cloud Build, submit under the dedicated least-privilege build
service account with `options.logging: CLOUD_LOGGING_ONLY` and resource-scoped
grants only on the regional build staging bucket and dedicated Artifact
Registry repository (no grants on the default Compute Engine service account),
and register the staging bucket for teardown.
Record image digest and verify the actual image, runtime UID, zoneinfo,
read-only source boundaries, compressed asset size, startup, memory, and no token
or fixture identifiers in logs. Never put a secret in Git, build arg, build log,
CLI history or image layer. The service expects the synthetic key mounted as
`/var/run/secrets/pulse-meter/key` (exact 64 lowercase hex characters, no newline).
No use of genuine meter key. Enforce min instances 0, max 1, concurrency 1, one
worker, 512 MiB initially as a feasibility target, 1 CPU and finite request timeout
with stop margin; verify actual RSS and startup, no arbitrary cap increases.
Use default private IAP-protected Cloud Run URL and no unauthenticated grants.
On an org-parented project where the owner authenticates with a consumer
`@gmail.com` account, Google's default managed IAP OAuth client treats the
account as external and returns "You don't have access" even when
`roles/iap.httpsResourceAccessor` is granted. Bind a single project-level
custom External Web OAuth client via `iap_web` `accessSettings.oauthSettings`
with authorized redirect URI
`https://iap.googleapis.com/v1/oauth/clientIds/<CLIENT_ID>:handleRedirect`
(keeping the client secret outside Git and chat) rather than switching to
Identity Platform (GCIP), which deploys an extra hosted-UI Cloud Run service
and changes the IAP `sub` claim format.
Only the exact owner subject/email and exact signed audience are accepted by the
app. Verify the service IAP policy and direct URL including old revisions:
no-access/wrong-account checks must return no data. Avoid alternate paths/tags.
Do not treat a signed assertion from another audience as authorization.

Administrator initializes the named database's exact registered run document
from `State(run,0,Control(epoch=...,generation=...,file_id=...))` with JSON field
`v` serialized as a compact string, with create-only precondition. Verify current
schema (including lease_origin), project and identity, before first request.
Runtime has no bootstrap/restore mutation path. Grant exact database access with
documented database-conditioned IAM and verify isolation independently; grant
only necessary bucket object operations and reader getAccessToken on exact reader.
Grant exact synthetic Drive file read access to reader only (already verified
existing grant can be reused); no Drive write scope. For actual changed-content
verification, explicitly approve ONE registered disposable synthetic Drive copy
of the independently verified original fixture, with exact non-public ACL;
never modify the retained original. Register the returned copy ID before service
configuration. Any owner-side update is restricted to that copy, preserving
its ID, exact reader ACL and history; append a synthetic provisional row or
metadata-only change as appropriate. Never count owner API writes as rclone
continuity. At the end, revoke the temporary reader grant and use that cleanup
transition to observe denial; delete only the registered disposable copy. Runtime must have no admin,
billing, project creation, backup/restore, permission-change or production access.
Retain external independent administrator for recovery. Confirm service metadata
project ID and number, runtime email, K_SERVICE, expected region/audience, exact
source file, epoch, source generation, baseline digest, opaque inventory and key
hash; all required factory parameters use PULSE_ prefix except K_SERVICE injected
by Cloud Run. `PULSE_FEASIBILITY_MODE=synthetic-only` must be explicit.

## 3. Consolidated gate evidence

Invoke only the isolated signed owner session. Record sanitized per-gate pass/fail
rather than raw access assertions, tokens, notes, fixture IDs, URLs or CSV contents.
No F03 replay. F04 revised source contract remains an approved fallback, not
rclone continuity. F05: before/media/after exact source, byte/hash/version,
E/C/D, one bounded renewal if needed, structured classification and H/A ordering.
F06: create-only reservation, immutable readback/promotion, exact-generation
cleanup with current/previous protection, abandoned and lost outcome reconciliation.
F07: real Firestore transaction read set/receipt replay, conflicting generations,
stale authority, ambiguous single Commit and original cutoff. Any additional
competing-instance test must be explicitly scoped and not relax deployment cap
outside that bounded test. No fault case creates genuine writes. F08: capture
actual cold/warm time and resident memory for representative bounded input; 8 MiB
and 60,000 rows are provisional, fail closed beyond them. F09: real owner Safari
portrait over Wi-Fi and cellular, actual Google sign-in and privacy lifecycle,
hide on refresh/close/background/back and deadline; mobile performance observed,
not promised. Do not claim instant cross-tab revocation or screenshot prevention.

F10: independent administrator captures pre-restore nonrollback epoch/high-water/
accepted-reference evidence, key hash, complete note/tombstone inventory and owner
acknowledgment of loss. Fence old service/identity and URLs; confirm isolation
before restoring into a distinct named database in this same project. Firestore
scheduled native backups run daily/weekly, so an exact backup may not exist in
the one-hour serving permit. Plan the overall cleanup window and native backup
availability explicitly; do not claim native backup success from a point-in-time
clone. A separately authorized PITR clone can exercise the fencing/copy-forward
mechanics within the same project, not substitute the original native-backup
requirement. Verify backup UID/source/time and database, separate recovery epoch
reservation outside restored data, copy exact verified cache bytes into the fresh
namespace, validate independent H/A evidence including retained high-version metadata and full note inventory with owner
review. Admin must copy the complete validated day documents to fresh epoch keys,
retaining meter and UTC anchors, pin IDs, original timestamps, generations and
delete tombstones; compare the complete independently reviewed inventory including
missing/deleted rows. Never copy old receipt documents into the new namespace;
retired receipt namespaces must never authorize new writes. Install
RECOVERY_LOCKED via admin transaction, verify before explicit admin reopen to
UNVERIFIED with no lease; demonstrate new IAP/runtime/Drive verification before
any disclosure. No ordinary owner-browser admin endpoint. Preserve old resources
until independent verification and then clean up exact authorized IDs.

F11: gross threshold/alert check during run and final incurred/lagged billing
review. F12: confirm the actual local pin/key state location or owner-confirmed
absence before genuine migration. Synthetic test proves neither genuine migration
nor authority to access private key or pins. Do not request actual secrets in chat.

## 4. End, reconcile, independently verify

Enforce external independent deadline/watchdog: runtime clock guard and transport
timeouts are not a guarantee that an already dispatched network request completes
before the deadline. Stop admission first, fence service and identities, cancel
only known eligible jobs, wait/reconcile outstanding ambiguous operations.
Inspect known exact resources and late arrivals. Remove only verified temporary
grants, exact synthetic fixture(s) created by this run, exact immutable object
generations and dedicated test resources from the intent registry. Retained
soft-deleted objects, backups, operations, image revisions, secret versions, IAM,
OAuth configuration and APIs need separate provider-aware reconciliation; never
disable shared APIs or delete the existing project. A resource deletion by itself
does not prove independent absence or stop delayed charges. No broad cleanup or
retries after ambiguous writes. If exact identity/authority is unclear, report
hold rather than guessing. Read back the final resource/IAM/Drive inventory via
independent authority; record final gross evidence and any delayed charge risk.
Update the existing checkpoint. No genuine migration, merge or deployment to
production unless explicitly decided after all empirical gates and review.

Official references: signed IAP headers and Cloud Run direct IAP; Firestore
native backups and PITR clone; Cloud Storage generation preconditions. These
support the API approach, not a claim current account permissions or services pass.

## 5. Sanitized checkpoint — 2026-12-22 synthetic trial

- **Passed live (custom External OAuth Direct IAP, `us-east1`):**
  - Unauthenticated requests redirected `302` to `accounts.google.com` with the
    custom `client_id` and no app data; only the IAP service agent held
    `roles/run.invoker`, and only the owner held `roles/iap.httpsResourceAccessor`.
  - Authenticated owner ES256 IAP JWT check reached the container (no GCIP
    hosted-UI service required, `iap.py` unchanged).
  - Live-Firestore non-transactional `get_document` fix verified (`store.py` /
    `pins.py` omit empty `'transaction'` oneof; `tests/cloud_wire_fixture.py`
    tightened).
  - Cold `POST /api/private/refresh`: **2.70s** (reader token mint → Drive
    pre/media/post → baseline SHA-256 & opaque inventory validation →
    create-only immutable GCS object `1.05 MiB`, `metageneration=1`, exact
    generation match → Firestore transactional promotion to `AUTHORIZED` /
    `ACCEPTED` / `SUCCESS`).
  - Cached `POST /api/private/refresh`: **14–62 ms**; lease renewal: **1.94s**;
    `POST /api/private/day`: **320–400 ms**; live `PUT /api/private/pin`:
    **390–482 ms** with `APPLIED` receipt persistence (`1` day doc, `2` live
    pins, `3` `APPLIED` receipts, zero container errors).
  - Minor note: browser `/favicon.ico` logged two non-blocking `404` responses.
  - Interim billing observation (2026-12-23, reporting lag still applies):
    `$0.06` gross MTD (`$0.05` prior Dec 14 Cloud Build + `$0.01` Dec 22 Run 1 /
    Run 2 Cloud Run; `$0.15` Dec forecast vs `$3.00` ceiling / `$1.00` alert;
    `$299.95` trial credits remaining).
- **Pending empirical gates (required before genuine-household / production
  authorization):** F04 rclone continuity, F05 changed-content and
  reader-revocation denial drill, F06 sweep and fault injection, F07
  conflicting-generation / stale-authority / ambiguous-commit fault drills,
  F08 resident memory (RSS) measurement, F09 iPhone Safari portrait
  Wi-Fi/cellular and visibility/deadline lifecycle checks, F10a PITR clone &
  copy-forward recovery drill, F10b scheduled native backup & restore drill,
  F11 final 24–48h lagged gross billing review, and F12 local genuine pin/key
  state confirmation.
- **Revised split execution plan (post-PR #3 Run 3 engineering audit):**
  - **Run 3A (F05–F09):** 60-minute service permit, 120-minute overall cleanup
    deadline (stop new tests at minute 50), explicit Cloud Build staging bucket,
    GCS soft-delete disabled on disposable buckets at creation, conservative
    `$0.50` per-run planning allowance within the `$1.00` alert / `$3.00` gross
    ceiling. Uses independent Firestore readbacks across the 180s refresh skip
    window, `telemetry.py` peak-RSS logs for F08, and separate `admin_harness.py`
    for F06/F07 fault drills.
  - **Run 3B (F10a — PITR recovery):** Separately authorized run reserving a
    nonexistent restore database name (created by Firestore clone), executing
    `admin_recovery.py` copy-forward (pins + tombstones, zero old receipts, CAS
    `RECOVERY_LOCKED` over the cloned old-epoch control doc, explicit reopen),
    and deploying the recovered service with `PULSE_DEPLOYMENT_MODE=recovery`.
  - **Run 3C (F10b — scheduled native backup):** Separately authorized extended
    window to exercise scheduled daily native backup and exact backup restore.
  - **Follow-up (F11):** 24–48h lagged gross billing reconciliation after each
    run.
- **Teardown verified:** Temporary Cloud Run services, named Firestore
  database, Secret Manager secret, Artifact Registry repository/images, runtime
  and Cloud Build staging GCS buckets all deleted and read back empty (`[]`);
  temporary IAM grants revoked; disposable synthetic Drive copy moved to Trash
  (original synthetic fixture untouched, Trash not emptied); reusable service
  accounts, shared APIs, and project-level custom OAuth `iap_web` setting
  retained.

## 6. Sanitized checkpoint — 2026-12-26 Run 3A & Run 3B synthetic trials

- **Baseline:** `main @ 992cf9b`, `us-east1`, isolated project reused,
  `PULSE_FEASIBILITY_MODE=synthetic-only`, zero changes to genuine collector,
  data, schedules, secrets, or the original synthetic Drive fixture.
- **Run 3A (`F05`, `F06`, `F07`, `F08`) — PASS:**
  - An initial 2026-12-24 attempt was aborted and torn down after a host DNS
    drop and deadline expiry before the clean 2026-12-26 Run 3A v2 pass.
  - Single Cloud Build (`e2-medium`, `CLOUD_LOGGING_ONLY`, `2m34s`, pinned
    image digest; container scanning API not enabled).
  - **F05:** Cold baseline (`ACCEPTED` / `SUCCESS`, `96/96` intervals,
    `0.97 kWh`), warm render and live UI pin (`APPLIED`), changed-content valid
    append (`ACCEPTED`, `current=g2`, `previous=g1`), metadata-only update
    (`METADATA_ONLY`, identical object/generation/digests, unchanged seq),
    invalid negative-kWh content (`CONTENT_REJECTED_AUTHORIZED`, rejection
    warning surfaced while preserving prior accepted data), third valid append
    (`ACCEPTED`, `current=g3`, `previous=g2`, `retired=[g1]`), and terminal
    reader ACL revocation (`HTTP 503`, `state=DENIED`, `classification=DENIED`,
    lease cleared, subsequent requests denied with zero mutations).
  - **F06:** `admin_harness.run_sweep_drill(..., require_clean_inventory=True)`
    passed (`removed=1`, `unknown=1`, `second_removed=0`,
    `protected_verified=2`, `retired_absent=1`, `retired_generations_verified=1`,
    `final_inventory_verified=True`). `run_lost_upload_ack_drill` and
    abandoned-reservation subtests remain outside Run 3A scope.
  - **F07:** Live UI `PUT`/`DELETE` pin (`APPLIED`, gen-2/3 tombstone), live
    Firestore `Pins.mutate()` create, replay, stale-`expected_generation`
    `CONFLICT`, delete tombstone, and stale-epoch rejection (zero write or
    receipt), and `admin_harness.run_f07_drill_sequence` passed (authority
    change rejected, ambiguous commit after `downstream_commits=1`, ambiguous
    commit before `downstream_commits=0`, dispatch cutoff `delay_fired=1` /
    `downstream_commits=0`, clean rollback/drain with zero stranded `CHECKING`
    state).
  - **F08:** `82` `pulse_rss` structured log events (`startup` `330 ms` /
    `111.4 MiB`, `refresh_import` `2,442 ms` / `132.3 MiB`, `refresh_changed`
    `2.08 s` / `148.0 MiB`, `refresh_unchanged` `1.37–1.58 s` / `148.0 MiB`,
    `refresh_current` `7–34 ms`, `day_render` `294–459 ms`, max peak RSS
    `148.0 MiB`); Cloud Monitoring `container/memory/usage` p99 `27` points,
    max `141.06 MiB` (27.5% of `512 MiB`).
- **Run 3B (`F10a` — PITR clone & copy-forward recovery) — PASS:**
  - Single Cloud Build (`e2-medium`, `CLOUD_LOGGING_ONLY`, `2m03s`, pinned
    image digest).
  - Source service (`PULSE_DEPLOYMENT_MODE=standard`) ingested baseline plus
    live UI pin and deleted gen-2 tombstone (`3` old-epoch receipts), captured
    pre-recovery note inventory digest, then fenced (source Cloud Run service
    deleted, source DB-conditioned IAM removed, `404` confirmed).
  - Named Firestore PITR clone completed into a distinct reserved database in
    the same project; `admin_recovery.py` copy-forward copied verified cache
    bytes into a fresh epoch namespace, migrated live pin plus gen-2 tombstone
    with zero old receipts, installed `RECOVERY_LOCKED` via CAS, and reopened
    via owner-approved admin reopen to `UNVERIFIED` with no lease.
  - Recovery service (`PULSE_DEPLOYMENT_MODE=recovery`, Direct IAP) verified
    unauthenticated `302` redirect, promoted cleanly on first owner session
    (`state=AUTHORIZED`, `classification=SUCCESS`, `content_status=METADATA_ONLY`,
    `inventory_digest_matches=true`, `new_epoch_receipts=0`), and confirmed
    exact live pin plus empty tombstoned interval in browser UI with zero
    warning.
  - Telemetry: source `8` `pulse_rss` events (max `127.1 MiB`, Monitoring p99
    `10` points, max `141.06 MiB`); recovery `7` `pulse_rss` events (max
    `135.7 MiB`, Monitoring p99 `4` points, max `141.06 MiB`).
- **Interim billing & teardown verification (2026-12-26):**
  - Interim owner-observed gross MTD during Run 3A/3B: `$0.07` (zero `$1.00`
    alert fired; 24–48h billing lag still applies).
  - Full teardown and independent readback verified after both Run 3A and Run
    3B: temporary Cloud Run services, named Firestore databases, runtime and
    Cloud Build staging GCS buckets (soft-delete `0s`), Secret Manager secrets,
    Artifact Registry repositories, and ongoing Cloud Builds all read back
    empty (`[]`); project IAM matched exact baseline bindings (build SA
    `roles/logging.logWriter` and owner retained); drive-reader SA IAM policy
    empty; disposable synthetic Drive copy moved to Trash (Trash not emptied);
    original synthetic Drive fixture verified intact (unchanged size, modified
    time, non-public ACL, and SHA-256).
- **Remaining open gates (required before genuine-household / production
  authorization):** `F04` rclone continuity (or revised source contract
  confirmation), deferred `F06` fault subtests (`run_lost_upload_ack_drill` /
  abandoned reservation) if required, `F09` real iPhone Safari portrait
  Wi-Fi/cellular and lifecycle checks, `F10b / Run 3C` scheduled daily native
  backup and exact backup restore, `F11` final 24–48h lagged gross billing
  review, and `F12` local genuine pin/key state location or owner-confirmed
  absence.
