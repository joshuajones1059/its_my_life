# Increment 1.4F — synthetic cloud integration candidate

Experimental branch, not deployment approval. Original local API, UI and collector
are unchanged. No provider calls occur on import. The new package is deliberately
not mounted on the current API. Use only an independently registered synthetic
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

Remaining build work: authenticated HTTP/IAP serving boundary, actual pin
transactions/receipts and migration, private response handling, recovery and
backup administrative entrypoint, constrained deployment and cleanup controller.
The launch command, IAP, service identity permissions, actual provider semantics,
timing, full container memory, iPhone Safari, costs and independent post-run
cleanup still require verification. No F05–F12 empirical pass, no F04 rclone
continuity pass, no merge/deployment implied. A direct-ID read path is not an
rclone write-continuity result.

Official API references for the candidate:
- https://developers.google.com/workspace/drive/api/reference/rest/v3/files/get
- https://cloud.google.com/iam/docs/reference/credentials/rest/v1/projects.serviceAccounts/generateAccessToken
- https://cloud.google.com/firestore/docs/reference/rpc/google.firestore.v1
- https://cloud.google.com/storage/docs/request-preconditions
- https://cloud.google.com/run/docs/securing/service-identity
