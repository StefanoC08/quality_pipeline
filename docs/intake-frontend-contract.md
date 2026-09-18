# Intake frontend ↔ Quality Pipeline contract

> Audience: the team building the frontend that uploads raw data exports into the intake S3
> bucket. This document defines what that frontend must write (S3 object + ledger row) for the
> Quality Pipeline to pick the file up and process it correctly.
>
> Status: **draft, 2026-09-14** — the Postgres schema below is already created and tested against
> a real Postgres instance (see `migrations/001_initial.sql` in the `quality_pipeline` repo); the
> AWS resources (S3 buckets, dedicated database on `falcon-hub-prod-db`) are requested in
> [PEO-6199](https://appen.atlassian.net/browse/PEO-6199), not yet provisioned. Several details
> below are marked **OPEN** — confirm them with the quality_pipeline team before the frontend's
> upload path is finalised.

## Why this exists

Today the pipeline finds new raw files by scanning a SharePoint-synced folder tree and hashing
file contents (`pipeline_lib/rawdata_fetch.py`). In the AWS target architecture there is no more
scan/hash step: **the intake frontend is the only writer of new-file information**. It uploads the
file to S3 and registers the upload as a row in the `file_ledger` Postgres table; the pipeline only
ever reads `file_ledger` for pending work, it does not list or hash the S3 bucket itself.

This is a hard dependency: if the frontend doesn't write (or writes incorrectly to) `file_ledger`,
the pipeline will never see the file, no matter how correctly it lands in S3.

## Where things live

| Resource | Value |
|---|---|
| Intake S3 bucket | `falcontools-quality-intake` (read/write requested for both sides in PEO-6199) |
| Postgres database | `quality_pipeline`, a dedicated database on the existing `falcon-hub-prod-db` RDS instance (PEO-6199, not yet provisioned — today only `falcon_db` exists on that instance, owned by Falcon Hub, **do not use it**) |
| Connection | Once provisioned, expect a Secrets Manager entry `falcontools/prod/quality-pipeline/DATABASE_URL` (same naming convention as `falcontools/prod/falcon-hub/DATABASE_URL`), and network access to the instance via the same Twingate connector used for `falcon-hub-prod-db` (see PEO-6128) or via a security-group rule if the frontend also runs as an AWS-hosted service |

## Tables the frontend touches

### `project` (read-only for the frontend)

Replaces the current Excel masterfile. The frontend needs this to know which projects exist and
how to build the S3 key for an upload (see below).

```sql
CREATE TABLE project (
    pipeline_full_segment_id   TEXT PRIMARY KEY,   -- e.g. 'a01TR00000hKP4qYAG-1' — use this as the pipeline's project identity
    mercury_project_id         TEXT NOT NULL,
    pipeline_segment           INTEGER NOT NULL DEFAULT 0,
    pipeline_segment_name      TEXT,
    project_name               TEXT,
    project_codename           TEXT,
    project_status             TEXT NOT NULL DEFAULT 'Active',
    ...
    raw_folder_prefix          TEXT,               -- intended S3 key prefix for this project's uploads
    project_config              JSONB NOT NULL DEFAULT '{}'::jsonb,
    ...
);
```

The frontend's project picker should query `SELECT pipeline_full_segment_id, project_name,
raw_folder_prefix FROM project WHERE project_status = 'Active'` (or whatever status set the
frontend should offer — **OPEN**: should non-Active-but-not-Hidden/Deprecated statuses like
"In Progress" be selectable? Today's pipeline still processes them, just logs a warning).

### `file_ledger` (frontend writes here on every upload)

```sql
CREATE TABLE file_ledger (
    id                  BIGSERIAL PRIMARY KEY,
    project_id          TEXT NOT NULL REFERENCES project (pipeline_full_segment_id),
    data_week           DATE NOT NULL,     -- the week-ending Friday this file's data belongs to
    s3_key              TEXT NOT NULL,     -- full key in falcontools-quality-intake
    current_etag        TEXT,              -- S3 ETag of the object just uploaded
    current_seen_at     TIMESTAMPTZ,       -- when the frontend registered this upload
    processed_etag      TEXT,              -- OWNED BY THE PIPELINE — never write this
    processed_at        TIMESTAMPTZ,       -- OWNED BY THE PIPELINE — never write this
    state               TEXT NOT NULL DEFAULT 'pending'
                             CHECK (state IN ('pending', 'processing', 'transformed', 'failed')),
    transform_info      JSONB,             -- OWNED BY THE PIPELINE — never write this
    output_keys         JSONB,             -- OWNED BY THE PIPELINE — never write this
    content_weeks       JSONB,             -- OWNED BY THE PIPELINE — never write this
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),

    UNIQUE (project_id, data_week, s3_key)
);
```

**Field ownership is split** — this is the most important part of the contract:
- The frontend owns: `project_id`, `data_week`, `s3_key`, `current_etag`, `current_seen_at`, and
  (only as described below) resetting `state` back to `'pending'`.
- The pipeline owns everything else (`processed_etag`, `processed_at`, `transform_info`,
  `output_keys`, `content_weeks`, and moving `state` through `processing`/`transformed`/`failed`).
  The frontend must never write these fields.

## Required write sequence per upload

1. Upload the file to `falcontools-quality-intake` at the agreed S3 key (see **OPEN** item on key
   format below). Capture the `ETag` returned by S3 on a successful `PutObject`.
2. Upsert a row into `file_ledger`:

```sql
INSERT INTO file_ledger (project_id, data_week, s3_key, current_etag, current_seen_at, state)
VALUES ($1, $2, $3, $4, now(), 'pending')
ON CONFLICT (project_id, data_week, s3_key)
DO UPDATE SET
    current_etag    = EXCLUDED.current_etag,
    current_seen_at = EXCLUDED.current_seen_at,
    state           = 'pending'   -- see OPEN note below on re-uploading a file the pipeline already processed
WHERE file_ledger.current_etag IS DISTINCT FROM EXCLUDED.current_etag;
```

The `WHERE` clause makes the upsert a no-op when the file's content hasn't actually changed
(same ETag) — avoids needlessly flipping an already-`transformed` row back to `pending`.

3. Do not attempt to set any other column. Do not delete rows. If an upload needs to be retracted,
   **OPEN**: this document doesn't yet define a retraction/delete path — flag it if the frontend
   needs one (e.g. a user uploading the wrong file).

## Open items to confirm together before building against this

1. **S3 key format**: the pipeline's working assumption (from `docs/refactor-plan.md`) is a direct
   mirror of today's convention: `<raw_folder_prefix>/WE YYYY.MM.DD/<original filename>` — but this
   is explicitly unconfirmed pending the actual intake design. Whatever the frontend decides, the
   exact same key must be written to `file_ledger.s3_key` and it must be stable (the pipeline reads
   the object at that key later — if the frontend renames/moves objects after upload, the ledger
   row must be updated too, there is no independent reconciliation step).
2. **`data_week` derivation**: does the frontend ask the uploader to pick the week explicitly, or
   derive it (e.g. "Friday of the current week") from the upload date? The pipeline's current
   `START_DATE_DEFAULT` gate (2025-07-01) still applies — data for earlier weeks won't be processed
   regardless of what's in the ledger.
3. **Re-upload / overwrite race**: if a file is re-uploaded while the pipeline is actively
   `processing` the previous version of the same `(project_id, data_week, s3_key)` row, the upsert
   above will flip `state` back to `'pending'` while a `processing` claim is in flight. The
   pipeline's claim query re-checks `current_etag IS DISTINCT FROM processed_etag` before acting,
   which should make this safe, but it hasn't been tested end-to-end yet — treat as a design risk
   to validate together, not a solved problem.
4. **Project picker scope**: which `project_status` values should be selectable in the frontend
   (see `project` table note above)?
5. **Retraction/delete path**: not yet defined (see step 3 above).
6. **Auth/network for the frontend itself**: how does the frontend authenticate to
   `falcontools-quality-intake` (S3) and to the `quality_pipeline` database — same IAM
   role/Secrets Manager pattern as the pipeline's Fargate task, or does the frontend run somewhere
   else with different access? Not decided yet; depends on where the frontend is hosted.

## What this replaces on the pipeline side

Once this contract is implemented, the pipeline drops entirely:
- `pipeline_lib/rawdata_fetch.py`'s folder-hash snapshot/diff logic (`generate_rawdata_snapshot`,
  `compare_rawdata_snapshots`) — no more full-tree scanning or content hashing by the pipeline.
- The `snapshot_rawdata_folders.csv` / `transformation_queue.csv` enqueue step as a separate stage —
  "pending work" becomes a plain `SELECT ... WHERE state = 'pending' AND current_etag IS DISTINCT
  FROM processed_etag` against `file_ledger`.

This is a smaller scope for the pipeline's own S3-ingestion work (`S19` in
`docs/refactor-plan.md`) than originally planned there — that document still describes the pipeline
itself listing S3 and computing ETags, which is now the frontend's job instead. `docs/refactor-plan.md`
needs a follow-up update to reflect this split; not done yet as of this document.
