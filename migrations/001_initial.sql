-- 001_initial.sql
-- Quality Pipeline: initial Postgres schema for the AWS target architecture (Fargate + RDS +
-- S3). Replaces: project_master_list.xlsx (masterfile), snapshot_rawdata_folders.csv +
-- transformation_queue.csv (queue/ledger), the 7 objective-cache CSVs + SQLite mirror, and
-- queue_lookup_cache.csv. See docs/refactor-plan.md S9 for design rationale.
--
-- This migration only creates schema. Historical data migration (masterfile content, raw
-- SharePoint file history, cache CSV content) into these tables is handled by another
-- process/team, out of scope here.

-- ── Registry: replaces project_master_list.xlsx ─────────────────────────────────────────

CREATE TABLE project (
    pipeline_full_segment_id   TEXT PRIMARY KEY,
    mercury_project_id         TEXT NOT NULL,
    pipeline_segment           INTEGER NOT NULL DEFAULT 0,
    pipeline_segment_name      TEXT,
    project_name               TEXT,
    project_codename           TEXT,
    project_status             TEXT NOT NULL DEFAULT 'Active',
    project_start_date         DATE,
    project_end_date           DATE,
    project_methodology        TEXT,
    project_metric             TEXT,
    project_data_type          TEXT,
    project_base                TEXT,
    granularity                 TEXT,
    raw_folder_prefix           TEXT,
    project_config              JSONB NOT NULL DEFAULT '{}'::jsonb,
    project_target               NUMERIC,  -- legacy fallback only; primary target source is objective_target
    created_at                   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at                   TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT project_full_segment_id_format
        CHECK (pipeline_full_segment_id ~ '^[A-Za-z0-9]{18}-[0-9]+$'),
    CONSTRAINT project_full_segment_id_matches_parts
        CHECK (pipeline_full_segment_id = mercury_project_id || '-' || pipeline_segment::text)
);

CREATE INDEX idx_project_mercury_id ON project (mercury_project_id);
CREATE INDEX idx_project_status ON project (project_status);

-- ── File ledger: replaces snapshot_rawdata_folders.csv + transformation_queue.csv ───────

CREATE TABLE file_ledger (
    id                  BIGSERIAL PRIMARY KEY,
    project_id          TEXT NOT NULL REFERENCES project (pipeline_full_segment_id),
    data_week           DATE NOT NULL,
    s3_key              TEXT NOT NULL,
    current_etag        TEXT,
    current_seen_at     TIMESTAMPTZ,
    processed_etag      TEXT,
    processed_at        TIMESTAMPTZ,
    state               TEXT NOT NULL DEFAULT 'pending'
                             CHECK (state IN ('pending', 'processing', 'transformed', 'failed')),
    transform_info      JSONB,
    output_keys         JSONB,
    content_weeks       JSONB,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),

    UNIQUE (project_id, data_week, s3_key)
);

CREATE INDEX idx_file_ledger_pending
    ON file_ledger (state)
    WHERE state = 'pending';
CREATE INDEX idx_file_ledger_project_week ON file_ledger (project_id, data_week);

-- ── QL sync state: replaces the queue's ql_sync column ──────────────────────────────────

CREATE TABLE ql_sync_state (
    project_id          TEXT NOT NULL REFERENCES project (pipeline_full_segment_id),
    reporting_week      DATE NOT NULL,
    ql_level            TEXT NOT NULL
                             CHECK (ql_level IN ('label', 'job', 'contributor', 'objective',
                                                  'workflow', 'project', 'stream')),
    input_fingerprint   TEXT,
    generated_at        TIMESTAMPTZ,
    ok                  BOOLEAN,

    PRIMARY KEY (project_id, reporting_week, ql_level)
);

-- ── Objective/target lookup cache: replaces the 7 CSVs + SQLite mirror ──────────────────
-- Column/key contracts mirror pipeline_lib/lookups/objective_cache.py's CacheSpec
-- definitions exactly (SPEC_PROJECT_OBJECTIVE .. SPEC_PROJECT_REGISTRY). refreshed_at
-- replaces the CSV manifest's per-file checksum/rowcount bookkeeping - Postgres
-- transactions make a half-synced set impossible, which was the manifest's whole reason
-- to exist.

CREATE TABLE project_objective (
    mercury_project_id      TEXT NOT NULL,
    project_objective_id    TEXT NOT NULL,
    project_objective_name  TEXT,
    refreshed_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (mercury_project_id, project_objective_id)
);

CREATE TABLE srt_cta (
    srt_id          TEXT PRIMARY KEY,
    cta_id          TEXT,
    refreshed_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE cta_objective (
    cta_id                   TEXT NOT NULL,
    mercury_project_id       TEXT NOT NULL,
    project_objective_id     TEXT NOT NULL,
    project_objective_name   TEXT,
    refreshed_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (cta_id, mercury_project_id, project_objective_id)
);

CREATE TABLE queue_objective (
    mercury_project_id       TEXT NOT NULL,
    rating_queue_name        TEXT NOT NULL,
    project_objective_id     TEXT NOT NULL,
    project_objective_name   TEXT,
    refreshed_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- NOT unique on (mercury_project_id, rating_queue_name): the same queue name can
    -- legitimately be shared by more than one objective - the ObjectiveResolver handles the
    -- ambiguity at lookup time, same as cta_objective. Do not "fix" this by adding a
    -- 2-column unique constraint.
    PRIMARY KEY (mercury_project_id, rating_queue_name, project_objective_id)
);

CREATE TABLE market_objective (
    mercury_project_id       TEXT NOT NULL,
    market                   TEXT,
    project_objective_id     TEXT NOT NULL,
    project_objective_name   TEXT,
    last_modified_date_utc   TIMESTAMPTZ,
    refreshed_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Keyed by project_objective_id, NOT deduped by market (2026-08 fix, see CLAUDE.md):
    -- two objectives of the same project can legitimately share a market. Never add a
    -- unique constraint on market here.
    PRIMARY KEY (mercury_project_id, project_objective_id)
);

CREATE TABLE objective_target (
    mercury_project_id       TEXT NOT NULL,
    project_objective_id     TEXT NOT NULL,
    target                   NUMERIC,  -- 0-1 scale, matches pipeline_utils.get_project_target
    refreshed_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (mercury_project_id, project_objective_id)
);

CREATE TABLE project_registry (
    mercury_project_id   TEXT PRIMARY KEY,
    project_name         TEXT,
    project_codename     TEXT,
    refreshed_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ── Queue lookup cache: replaces queue_lookup_cache.csv ─────────────────────────────────

CREATE TABLE queue_lookup_cache (
    queue_id     TEXT PRIMARY KEY,
    queue_name   TEXT,
    updated_at   TIMESTAMPTZ
);

-- ── Run log ──────────────────────────────────────────────────────────────────────────────

CREATE TABLE pipeline_run (
    id            BIGSERIAL PRIMARY KEY,
    stage         TEXT NOT NULL,
    started_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at   TIMESTAMPTZ,
    ok            BOOLEAN,
    summary       JSONB
);
