# Quality Pipeline — Technical Documentation

> **UPDATE 2026-08 (QL refactor)** — parts of this document are superseded. The sources that
> win over this file in case of conflict: `CLAUDE.md` and `docs/project-objective-plan.md`
> (update box at the top). In short:
> - The legacy report layer has been **removed**: no more `olap_sync.py`, `sql/queryrun.py`, the ~30
>   `smr-*`/`uqv2-*`/`dmp-*` templates, the legacy parquet in `Data_Transformed/` (frozen, no longer
>   written), CQR and SPOTCHECK. The temporary bridge that regenerated `smr-*`/`uqv2-quality-rater`
>   for the old PBI dashboard (`legacy_support.py`/`legacy_support_preagg.py`) has been removed as
>   well: the old dashboard, frozen on the CSVs already written in `OLAP_Export/Export`, receives
>   nothing new — PREAGGREGATED/legacy "AGGREGATE" projects too now write exclusively into the QL
>   ladder, see Stage 3 below).
> - The new output is the **QL ladder**: 6 weekly tables (label, job, contributor,
>   objective=market, workflow=segment, project) derived from the **eval** table (formerly "UQv2", now
>   level 0 of the ladder, parquet only, `*_ql-eval.parquet` files) via `pipeline_lib/sql/levels/`,
>   written in dual format under `Data_Tables/{parquet,csv}/`.
> - **New registry and roots (2026-08-05)**: `PIPELINE_ROOT_PATH=c:\quality_pipeline` (SharePoint
>   junction) with `project_master_list.xlsx` at the root (explicit segments,
>   `pipeline_full_segment_id` = `<mercury>-<seg>`, no `_project_target`);
>   `RAWDATA_ROOT_PATH=c:\quality_raw_data` (folders `<mercury>-<seg>_<clean_name>_<segment_name>`,
>   i.e. prefix = Pipeline Project ID; id format validated by the loader, malformed rows excluded).
>   Dedicated modules: `mod_<pipeline_project_id>_<Codename>.py` (hyphen is fine, loaded via importlib).
>   The old trees (c:\dashboard, c:\rawdata, incl. `OLAP_Export/`, `Data_Process/`,
>   `Data_Transformed/`, `UniversalQualityV2/`) have been **fully deprecated**: the
>   `USE_PIPELINE_STATE` toggle that allowed pointing at them no longer exists, the pipeline only
>   knows the current layout.
> - Stages: `--auto` = snapshot → enqueue → objective-sync → transform → **ql** → pbi. The queue uses the
>   `ql_sync` column.
> - Areas under `PIPELINE_ROOT`: `Data_Tables/` and `Pipeline_State/{queues,cache,logs}` — single layout,
>   no legacy alternative.
> - Corrections to this document: the log is in `Data_Process/pipeline.log` (not `Data_Process/logs/`),
>   the default `segment` for projects without a suffix is `"0"` (not `"1"`).

## Overview

The Quality Pipeline is a modular, incremental ETL system that ingests raw quality-evaluation data (audits, multi-reviews, rubric-based assessments), transforms it into the canonical eval table (parquet; the schema formerly called "Universal Quality V2"/UQv2) and derives the QL level tables (parquet + CSV) for Power BI consumption.

The pipeline is driven entirely by a central project registry (`project_master_list.xlsx`) and a JSON-based DSL embedded within it that instructs each transformation module how to read and normalise every project's raw data. See [dsl-reference.md](dsl-reference.md) for the full DSL specification.

---

## Directory Layout

```
quality_pipeline/
├── main.py                              # CLI entry point
├── sql_client.py                        # Interactive DuckDB/Streamlit query tool
├── requirements.txt
├── .env                                  # Runtime paths and webhook URL
│
├── pipeline_lib/
│   ├── config.py                        # Central configuration (paths, schemas)
│   ├── logging_config.py                # Rotating file logger
│   ├── pipeline_utils.py                # Shared utilities
│   ├── queues.py                        # CSV-backed queue managers
│   ├── rawdata_fetch.py                 # Snapshot generation and comparison
│   ├── transform_rawdata.py             # Transformation orchestration (+ objective freezing)
│   ├── preaggregated_engine.py          # PREAGGREGATED-module dispatch (no granular data;
│   │                                     # formerly aggregate_engine.py)
│   ├── ql_sync.py                       # QL level-table materialisation (Data_Tables)
│   ├── lookups/
│   │   ├── objective_cache.py           # Objective/market/target cache: durable CSVs on SharePoint,
│   │   │                                 # derived local SQLite mirror (see CLAUDE.md)
│   │   └── mode_client.py               # Canonical Mode Analytics REST client
│   ├── powerbi.py                       # Power BI webhook trigger
│   │
│   ├── project_transformers/
│   │   ├── dispatcher.py                # Routes data to the correct module
│   │   ├── transformer_utils.py         # Shared transformation helpers
│   │   ├── mod_halo.py                  # HALO rubric transformer
│   │   ├── mod_generic.py               # Generic audit / multi-review transformer
│   │   ├── mod_cvs.py                   # CVS transformer
│   │   ├── mod_uqd.py                   # UQD transformer
│   │   ├── mod_gala.py                  # GALA transformer
│   │   └── mod_<pipeline_project_id>_<Codename>.py   # Ad-hoc per-project transformers (ADHOC module)
│   │                                     # AND per-project PREAGGREGATED reshape modules — same
│   │                                     # folder/naming convention for both; no separate
│   │                                     # aggregate_transformers/ package exists
│   │
│   └── sql/
│       ├── mode/                        # Mode Analytics queries for the objective cache
│       └── levels/                      # QL table ladder
│           ├── runner.py                # Strict renderer + DuckDB assembly
│           ├── fact_{base}.sql          # Post-consensus fact, one per base
│           ├── fact_job.sql             # Shared job-grain intermediate
│           └── level_{level}.sql        # 6 shared, base-agnostic projections
│
```

---

## Filesystem Conventions

### Raw Data (`RAWDATA_ROOT_PATH`)

```
RAWDATA_ROOT_PATH/                                          (e.g. c:\quality_raw_data)
└── <pipeline_project_id>_<clean_name>_<segment_name>/      ← masterfile's `_raw_folder_name` column
    ├── WE 2025.01.10/
    │   ├── rawdata_file.csv
    │   └── rawdata_file_report_20250110120000.txt   ← auto-generated ingestion report
    ├── WE 2025.01.17/
    └── ...
```

- Top-level project folders are discovered by a plain prefix match on `<pipeline_project_id>_`
  (the full `<mercury>-<segment>` id); a non-conforming name only produces a loader warning.
- Week folders are named `WE YYYY.MM.DD` where the date is the **Friday** (week-ending date).
- The pipeline creates missing week folders automatically during the snapshot stage.
- Files containing `notused` in their name are always skipped.
- An optional **rater exclusion file** (`_exclusion.csv` / `_exclusion.xlsx`, see
  [Rater exclusion file](#rater-exclusion-file)) may sit next to the raw data; it is never treated as
  raw data.

### Rater exclusion file

Per-week list of raters whose rows are left out of that week's quality metrics (FOB-551 — typically
raters still in training working in the production queues). Implementation:
`pipeline_lib/rater_exclusion.py`; operator guide: [rater-exclusion-guide.md](rater-exclusion-guide.md).

- **Name** (case-insensitive): `^_?exclusion[^.]*\.(csv|xlsx)$`. Matched before `files_filter`, so it
  is never enqueued as raw data (PREAGGREGATED globs skip it too). Several files in one week folder are
  combined (union of IDs) with a warning.
- **Scope**: the week folder it sits in — every raw file of that week.
- **Reading**: CSV as text (delimiter sniffed, UTF-8 then Latin-1); XLSX always the **first sheet**
  (not `load_df_from_filepath()`'s `spotcheck_data` preference), cell types kept. Header row optional.
- **IDs**: whitespace/NBSP, leading `'`/`#`, quotes and `{}` stripped, trailing `.0` dropped. Valid =
  numeric with > 10 digits, or UUID (lowercased, matched case-insensitively). A numeric Excel cell with
  more than 15 digits ending in `0` is rejected (Excel precision loss).
- **Role column** (optional, found by header name — `role`/`status`/`stage`/`tag`/`type` with at
  least one known role value — or by content, >= 50% known role values): only the IDs of the
  **Training** rows (`training`/`trainee`/`in training`, overridable with the DSL `exclusion_roles`)
  are extracted. Every other row is discarded — its ID is **never** used as an allow-list, so an ID
  with both a Training and a Production row is excluded. Without a role column every valid ID in the
  file is excluded. The role column is detected first so the ID-column coverage is computed on the
  Training rows only (broken IDs on Production rows don't matter).
- **ID column**: candidates are the columns with >= 80% valid IDs; several candidates are resolved by
  header name (`srt` > `workerid`/`raterid`/`contributorid`/`userid` > `id`); still ambiguous, or none
  → item fails.
- **Errors fail the item** (`transform_error` = `exclusion_file_empty` / `_unreadable` /
  `_no_id_column` / `_ambiguous_id_column` / `_invalid_id`): an invalid ID on a row to exclude, or an
  unreadable/empty file. Ignoring a broken file would silently put the excluded raters back in.
  A raw file whose rows all belong to excluded raters fails with `all_rows_excluded`.
- **Where it applies**: `transform_rawdata.process_file()`, right after the dispatcher, on the
  transformer output's `rater_id` — every module, no per-module code. Dropped rows are counted as
  `skipped_excluded_rater` (the module's `rows_after_transformation`/`rows_final` is lowered by the
  same amount so the funnel balances; the count is in transformed rows, e.g. one per label for HALO).
  PREAGGREGATED: `preaggregated_engine` drops the excluded raters from every *declared* level carrying
  `rater_id` before `build_ladder()`, so cascaded levels are rolled up from filtered rows; a declared
  level without `rater_id` is kept as-is with a warning (it still counts them).
- **Report**: every ingestion report states whether an exclusion list was provided (`Exclusion file :`
  line in CONFIGURATION — `none provided` / `provided (<files>) - N IDs, M found and excluded` /
  `provided but INVALID`), and a `RATER EXCLUSION FILE` section gives the file, sheet, ID/role column
  and why, rows read/kept, rows excluded, the **list of excluded SRT IDs actually found in the data**,
  and the IDs never seen in the file (lists capped at `rater_exclusion.IDS_SHOWN`, counts always
  complete — `transform_info` also lands in the queue CSV), plus diagnosis notes.
- **Change detection**: see Stage 1 — editing the file re-processes the week automatically.

### Pipeline Working Directory (`PIPELINE_ROOT_PATH`)

```
PIPELINE_ROOT_PATH/                        (e.g. c:\quality_pipeline, junction into the SharePoint library)
├── project_master_list.xlsx               ← project registry (control file, user-maintained)
│
├── Data_Tables/                            the table ladder (parquet canonical + csv for Power BI)
│   ├── parquet/
│   │   └── <owner_id>/<yyyy-mm-dd>/
│   │       ├── <owner_id>_<yyyy-mm-dd>_<label>_C<yyyymmdd>_ql-eval.parquet   ← level 0, transform output
│   │       └── <owner_id>_<yyyy-mm-dd>_ql-<level>.parquet                    ← levels 1-6, --ql output
│   └── csv/
│       └── <owner_id>/<yyyy-mm-dd>/<owner_id>_<yyyy-mm-dd>_ql-<level>.csv    ← Power BI reads csv/ only
│                                            (PREAGGREGATED projects write into this same layout too —
│                                             no distinct legacy filename; see `data_origin` column)
│
└── Pipeline_State/                          mutable state
    ├── queues/    (snapshot_rawdata_folders.csv, transformation_queue.csv)
    ├── cache/     (queue_lookup_cache.csv, objective-cache CSVs + manifest)
    └── logs/      (pipeline.log*)
```

`<owner_id>` = `pipeline_project_id` (full `<mercury>-<segment>` id) for levels 0–5, and
`mercury_project_id` for the cross-segment `ql-project` level.

**`ql-stream`** (2026-08) is an additional table alongside levels 1-6, same `<owner_id>` as levels
0-5, but not part of the numbered ladder: a rollup by `(rating_queue_name, project_objective_id)`,
parallel to `ql-contributor`/`ql-objective` rather than another rung between them, because
project_objective and rating_queue have no fixed hierarchy (verified N:M on real data). Unlike
`ql-contributor`/`ql-objective`, PO stays IN the key here (a genuine per-PO drill-down within a
specific queue); `market`/`market_overridden` ride along as informational columns only (PO→market is
n:1, so they never re-split a group). It lives in `cfg.QL_SQL_ONLY_LEVELS`, excluded from the
`preaggregated_engine.build_ladder()` cascade because the generic rollup can never derive a real
per-queue split for any engine (not because PREAGGREGATED can't have queue data) — a PREAGGREGATED
module may declare it directly via `source_grains` if its source carries that grain. Every project
carries the table nonetheless (2026-09): when "stream" is not declared, `build_ladder()` writes the
queue-less cut of the produced `objective` rows (`rating_queue_id`/`rating_queue_name` NULL, measures
copied verbatim — `derive_stream_from_objective()`), i.e. exactly what `level_stream.sql` returns for
an eval project whose transformer emits no rating queue. `utils/ql_backfill_stream.py` fills
historical weeks the same way from their existing `ql-objective` parquet. See CLAUDE.md's QL table
ladder section and `pipeline_lib/sql/levels/level_stream.sql` for the full reasoning.

**The label ladder** (2026-09, `cfg.QL_LABEL_LEVELS`): `ql-contributor-label`, `ql-objective-label`,
`ql-workflow-label`, `ql-project-label` — the twins of levels 3–6 with `label` added to the key, so
per-label scores can be read per rater / objective (= market) / segment / project (the Churchill
feeds' "questions" are labels). `ql-label` is the shared base of both chains. Rules: `jobs_total`/
`jobs_correct` always NULL (a job spans several labels), hence `score` label-based for every base
and `accuracy == score_label`; no target panel. Templates `level_<twin>_label.sql` read the `fact`
table only; `ql-project-label` is computed from the same sibling-segment union as `ql-project`
(`cfg.QL_PROJECT_GRAIN_LEVELS`). PREAGGREGATED: `build_ladder()` rolls the chain up from whatever
label grain the module declares (`source_grains`), or writes degenerate `label` NULL copies of the
standard levels when none is declared (`derive_label_level_from_twin()`). `ql-stream-label`
(`stream_label`, `level_stream_label.sql`) is stream's label twin — key (queue, PO, label) — declare-only
like stream; undeclared, it is the cut of `objective_label` with the queue NULL (or of `stream` with
the label NULL when the module has no labels). Backfill of historical weeks:
`utils/ql_backfill_label_ladder.py`. See CLAUDE.md for the full rule set.

**Fully deprecated and removed**: the old `USE_PIPELINE_STATE=0` layout (the frozen `c:\dashboard` /
`c:\rawdata` trees — `Data_Process/`, `OLAP_Export/`, `Data_Transformed/`, `UniversalQualityV2/`).
The pipeline no longer has any code path that reads or writes those trees; the layout above is the
only one that exists.

---

## Pipeline Stages

> Stages 1–5 are documented here (snapshot, enqueue, transform, QL sync, Power BI refresh). The
> project-status-sync and cache-sync stages are covered in `CLAUDE.md` ("Pipeline stages" — Stage 0
> and Stage 3 there).

### Stage 1 — Snapshot (`--snapshot`)

**Entry point:** `rawdata_fetch.generate_rawdata_snapshot()`

For every project in `project_master_list.xlsx`, and for every week-ending date in the project's active range, the stage:

1. Builds the expected week folder path (`WE YYYY.MM.DD`).
2. Computes a fast MD5 hash of the folder's contents (filename + size of each CSV/Excel file).
3. Compares the hash against the previous snapshot. If unchanged, copies the prior state with no I/O.
4. If changed, scans the folder: filters files by the project's `files_filter` regex, validates their dataset type against the declared `dataset_type`, and records each file's hash.
5. Appends one row per project/week to `snapshot_rawdata_folders.csv` with a new auto-incremented `snapshot_id`.

Rater exclusion files are skipped by the scan (never raw data) but fingerprinted
(`rater_exclusion.folder_fingerprint()`, content hash of every `_exclusion*` file, `""` when none) into
each valid file's `exclusion_hash`. `compare_files_list()` keys a file on `(hash, exclusion_hash)`, so
adding, editing or removing the exclusion file re-enqueues every raw file of that week; snapshots
predating the key read it as `""`, so folders without an exclusion file never re-enqueue spuriously.
When a folder holds an exclusion file, its folder hash is salted with `rater_exclusion.SNAPSHOT_SALT`,
which forces a one-off rescan of folders that already held one before the feature existed.

**Key output:** A new snapshot batch in `snapshot_rawdata_folders.csv`.

The `SnapshotManager` uses file locking (`.lock` files, 30 s timeout) to prevent concurrent writes.

---

### Stage 2 — Enqueue (`--enqueue`)

**Entry point:** `rawdata_fetch.compare_rawdata_snapshots()`

Compares the two most recent snapshots (by `snapshot_id`) to identify files that are new or whose hash has changed:

1. Right-joins the current snapshot onto the previous one by `(project_id, data_week)` (`project_id` = Pipeline Project ID).
2. For each row where `folder_hash_prev != folder_hash_curr`, calls `compare_files_list()` to find files whose hash does not appear in the previous snapshot.
3. Pushes each new file as an item into `transformation_queue.csv` with status `enqueued`.

If no previous snapshot exists, all files with valid data are enqueued.

**Key output:** New rows in `transformation_queue.csv` with `transform_status = "enqueued"`.

---

### Stage 3 — Transform (`--transform`)

**Entry point:** `transform_rawdata.transform_enqueued_items()`

For every `enqueued` item in `transformation_queue.csv`:

1. Loads project metadata (including the DSL `project_config` JSON) from `project_master_list.xlsx`.
2. Loads the raw file with `load_df_from_filepath()` — tries strict CSV parsing first, falls back to permissive parser, then Excel.
3. Loads the week's optional rater exclusion file (see [Rater exclusion file](#rater-exclusion-file));
   a broken one fails the item here, before the transform. It is applied to the transformer output
   right after step 5, followed by the optional `min_instances_per_job` filter (top-level DSL key:
   drops every job rated by fewer than N distinct raters, counted as `skipped_below_min_instances`
   in the ingestion report; see [dsl-reference.md](dsl-reference.md#min_instances_per_job)).
   Loads optional enrichment files if declared in `module_config`:
   - `workflow_map` → a roster CSV mapping rater IDs to market codes.
   - `email_srt_map` → a CSV mapping email addresses to SRT contributor IDs.
4. Runs pre-processing (column renaming, string replacements, regex replacements) defined in `module_config`.
5. Dispatches the dataframe to the correct transformer module via `dispatcher.process_dataframe()`.
6. Runs post-processing: maps rater IDs to workflow/market codes if a roster was loaded.
7. Computes `content_week` (Friday of the week of each job date).
8. Saves one Parquet file per unique `content_week` in the output folder — the eval table (`*_ql-eval.parquet`), level 0 of the QL ladder.
9. Updates `transformation_queue.csv` with `transform_status = "transformed"` and records output filenames and content weeks.
10. Writes a plain-text ingestion report (`.txt`) next to the raw file.

**Key output:** eval Parquet files (`*_ql-eval.parquet`) under `Data_Tables/parquet/<owner>/<week>/`.

**Exception — `module: "PREAGGREGATED"` projects** (legacy DSL value `"AGGREGATE"`, canonicalised to
`"PREAGGREGATED"` in `process_item()` before dispatch): these have no granular data and never produce
eval Parquet. `process_item()` branches before step 2 above and routes to
`preaggregated_engine.process_preaggregated_item()` (formerly `aggregate_engine.py`), which re-globs
the project's weekly raw folder for each `file_pattern` declared in `module_config.source_grains`
(fallback: the legacy key `aggregation_levels`, same shape) and hands the concatenated result to the
project's `pipeline_lib/project_transformers/mod_<pipeline_project_id>_<Codename>.py` — the **same**
package `ADHOC` uses, not a separate one. Every declared level key must be one of `cfg.ALL_QL_LEVELS`
(the six QL levels `cfg.QL_LEVELS`, the declare-only `cfg.QL_SQL_ONLY_LEVELS`, e.g. `"stream"`, and
the label ladder `cfg.QL_LABEL_LEVELS`, e.g. `"contributor_label"`); an
unknown key is a loud, item-failing `ValueError` — there is no legacy CSV fallback anymore. A
`QL_SQL_ONLY_LEVELS` member like `"stream"` may be **declared** here (written as-is if the module
produces it) but is never generically rolled up — the cascade below walks `cfg.QL_LEVELS` only, since
PO↔rating_queue is many-to-many for any engine, not a coarsening; an undeclared `"stream"` is instead
written as the queue-less cut of `objective` (NULL queue, measures copied verbatim). `preaggregated_engine.build_ladder()` then cascades the declared level(s) up the
rest of the ladder: a coarser, non-declared level is derived (first offered to the module via the
`CASCADE_LEVELS_HANDLED` opt-in protocol, else by the generic `_rollup()`, which mirrors the four
`level_<level>.sql` templates in Python); a level finer than every declared grain stays absent
(logged once). `ql-project` is skipped with a warning when sibling segments are present (the SQL
path's cross-segment recompute owns that level). Every level actually produced — declared or
cascaded — is written as a real QL table via `ql_sync.write_ql_table` (same ladder as the
DuckDB-derived levels, distinguished by a trailing `data_origin` column: `"preaggregated"` vs
`"preaggregated_rollup"`). This skips the dispatcher and eval/Parquet output entirely. The queue item
is marked `transform_status = "transformed"` and pre-marked `ql_sync = "aggregate"` in the same step
(historical marker name, not renamed; no eval parquet either way), so it is excluded from the
ordinary QL sync stage below. Because the engine concatenates all files matching a `file_pattern`
into one frame (dropping the source filename), a module whose workflow identity lives only in the
filename — one file per workflow per week — re-globs the weekly folder itself and emits one row per
file (see `mod_a01TR00000hKP4qYAG-1_Teapot.py`). See
[dsl-reference.md](dsl-reference.md#module-preaggregated) for the DSL contract.

---

### Stage 4 — QL Sync (`--ql`)

> The legacy OLAP report layer (`olap_sync.py`, the ~30 per-base `smr-*`/`dmp-*` SQL templates,
> `queryrun.py`/`SafeDict`) has been removed from the repo — see the update note at the top of this
> document and `CLAUDE.md`. This stage is what replaced it.

**Entry point:** `ql_sync.ql_sync()`

For every item in `transformation_queue.csv` ready for QL sync (empty `ql_sync` column), derives the
six QL level tables — label, job, contributor, objective, workflow, project — from the
post-consensus fact via DuckDB (`pipeline_lib/sql/levels/`); see `CLAUDE.md` for the full ladder
definition, row keys, and score semantics. Writes parquet + CSV under `Data_Tables/`. Marks the
queue item's `ql_sync` column `true` on success, `failed` on error (never silently skipped).

**Key output:** Parquet + CSV under `Data_Tables/{parquet,csv}/<owner>/<week>/`.

---

### Stage 5 — Power BI Refresh (`--pbi`)

**Entry point:** `powerbi.powerbi_refresh()`

Sends a POST request to the webhook URL configured in `PBI_REFRESH_WEBHOOK_URL`. In `--auto` mode
this stage is skipped only if both the QL sync and the transform stage produced zero successes (see
`CLAUDE.md`, Stage 6 note, for the PREAGGREGATED-path exception).

---

### Stage 6 — Quality Intake upload (`--intake-push`)

**Entry point:** `pipeline_lib.intake.push.intake_push()`. Last stage of `--auto`, before the
snapshot cleanup. It runs only while the v1 and v2 pipelines run in parallel (v2 ADRs 0050 and
0053), and it is disabled when `INTAKE_API_TOKEN` is not set.

It uploads to Quality Intake (pipeline v2) the raw files v1 picks up. The stage is best effort:
a failure is logged and tracked, and never fails the v1 run.

- **What it looks at.** The segment-weeks whose v1 folder hash changed between the snapshot
  this stage processed last time and the current one, from week `2026-10-02` (Intake's earliest
  week) up to the current week. It also retries the segment-weeks an earlier run left pending.
  On its first run the base is the previous snapshot, so nothing is sent for the past.
- **Segment mapping.** The v1 id is mapped to the QPL segment id through
  `pipeline_lib/intake/legacy_segment_ids.csv`, a copy of v2's fixed mapping (ADR 0035). A
  segment missing from it is tracked as `unmapped_segment`. A segment Intake doesn't show is
  tracked as `segment_not_in_intake`.
- **What it sends.** For each segment-week, the files that Intake doesn't hold under the same
  name and size. They go in one max-compression zip per call, posted as `source=legacy`: no
  held preview, and the week runs right away. Files that fail v2's validation stay `ignored`
  in v2 with their reason.
- **No v1 filter.** v1 sends what it found, not what it would use: zero-byte files and files
  with no data row are sent too. v2's checks stand on their own.
- **What it leaves out.**
  - v1 artifacts: `_report_`, `_market-resolution_` and `_po-resolution_` files.
  - `notused` files.
  - Hidden and system files (`.`, `~$`, `desktop.ini`).
  - Subfolders.
  - What the API refuses outright: extensions other than `.csv`/`.xls`/`.xlsx` unless the
    file is a DSL enrichment file, and invalid file names. A member the API refuses gets the
    whole zip refused, so these files are listed in `files_left_out` instead.
- **What it never does.** It never propagates deletions. It skips a week that has a no-data
  declaration (`declared_no_data`) or that holds files uploaded by hand through Intake
  (`team_upload`).
- **Errors.** Network errors, 401, 5xx and an exhausted time budget leave the segment-week
  pending. A 4xx refusal is recorded and not retried until the folder changes again.

Tracking files, in `Pipeline_State/queues/`:

| File | Content |
|---|---|
| `intake_push_attempts.csv` | One row per segment-week handled per run: outcome (`uploaded`, `nothing_to_send`, `skipped`, `refused`, `error`), reason, HTTP status and detail, files sent and left out, and the week's `run.blocked_by` and state. |
| `intake_push_files.csv` | One row per uploaded file, with its `raw_file_id`. Refreshed at each run from the week status until the file reaches a final v2 state: state, ignored reason, job status and error, preview anomaly codes, and QL state. Tracking stops after 30 days. |
| `intake_push_state.json` | The last processed snapshot id, and the pending segment-weeks. |

The API token is a personal Intake token (`qpi_…`) belonging to an Intake admin, since
`source=legacy` is refused to uploaders. It lives in `.env` only.

---

## Running the Pipeline

```bash
# Full automated run (all stages in order)
python main.py --auto

# Run individual stages
python main.py --snapshot
python main.py --enqueue
python main.py --transform
python main.py --ql
python main.py --pbi
python main.py --intake-push
```

In `--auto` mode, Power BI refresh is skipped only if both the QL sync and the transform stage
produced zero successes.

---

## Configuration

### `.env`

The canonical name is `.env`, resolved relative to the repo root.

```env
RAWDATA_ROOT_PATH=C:\rawdata
PIPELINE_ROOT_PATH=C:\dashboard
PBI_REFRESH_WEBHOOK_URL=https://...
# Quality Intake upload (stage 6); no token: the stage is disabled
INTAKE_API_TOKEN=qpi_...
# Optional: INTAKE_API_BASE_URL (default https://falcon.appen.com/quality-intake/api),
# INTAKE_PUSH_MAX_SECONDS (default 1800)
```

### `config.py` — Key Settings

| Constant | Purpose |
|---|---|
| `START_DATE_DEFAULT` | No data before this date is ever processed (`2025-07-01`) |
| `DATASET_HEADER` | Maps dataset type names to their required column sets |
| `EVAL_DTYPES` | Column order and fixed dtype for the eval table's parquet output (formerly `UQ_V2_DTYPES`) |
| `PBI_REFRESH_WEBHOOK` | Power BI dataset refresh webhook URL (loaded from env) |

The old `OUTPUT_LEGACY`/`OUTPUT_UQV2` toggles (legacy dual-format Parquet writes) no longer exist —
today the transform stage writes a single eval parquet per `content_week`.

---

## Project Masterfile

`project_master_list.xlsx` is the central registry (renamed from the legacy `project_masterfile.xlsx`,
which existed only under the now-removed `USE_PIPELINE_STATE=0` tree). The pipeline reads the
**"Project List"** sheet and filters out rows with `_project_status` of `"Hidden"` or `"Deprecated"`.
One row = one project-segment: the pipeline identity everywhere in code/queues/filenames is the
**full segment id** (`_pipeline_full_segment_id` = `<mercury>-<segment>`), not the bare Salesforce id.
See `CLAUDE.md` ("Architecture") for the full registry/id model, including the legacy `n<digit>`
masterfile shape `load_project_info()` still accepts and normalises.

Every column used by the pipeline is prefixed with `_`; the prefix is stripped at load time.

| Column | Type | Description |
|---|---|---|
| `_mercury_project_id` | string | Mercury Project ID (no segment), e.g. `a01Hs00001ocUa3IAE` |
| `_pipeline_segment` | string | Segment number (`"0"` default when a project has no explicit segments) |
| `_pipeline_segment_name` | string | Human-readable segment name |
| `_pipeline_full_segment_id` | string | **Pipeline Project ID**: `<mercury>-<segment>`, e.g. `a01Hs00001ocUa3IAE-0` (called `project_id` in code, queues and filenames) |
| `_project_name` | string | Human-readable project name |
| `_project_codename` | string | Short internal identifier |
| `_project_status` | string | `"Active"`, `"Hidden"`, or `"Deprecated"` |
| `_project_is_active` | boolean | Controls folder hash calculation |
| `_project_start_date` | date | Earliest week to process (clamped to `START_DATE_DEFAULT`) |
| `_project_end_date` | date | Latest week to process (null = ongoing) |
| `_project_methodology` | string | Human label, e.g. `"Audits"`, `"Multi-Review"` |
| `_project_metric` | string | Selects the `score` primary metric at QL time — see `CLAUDE.md` ("QL score semantics") |
| `_project_base` | string | `"halo"`, `"multi"`, `"audit"`, or `"ordm"` — selects the `fact_<base>.sql` derivation |
| `_raw_folder_name` | string | Name of the raw data folder under `RAWDATA_ROOT_PATH` (Excel formula `=CONCAT($U2,"_",$AE2,"_",$T2)`) |
| `_project_config` | JSON string | **DSL configuration** — see [dsl-reference.md](dsl-reference.md) |

`_project_target` no longer exists as a masterfile column: quality targets now come from the
objective/target lookup cache (per-objective, with a masterfile fallback only inside the QL SQL —
see `CLAUDE.md`).

**Segment notation (legacy).** The old convention was a project ID ending with `n<digit>` (e.g.
`a01Hs00001ocUa0IAEn2`) to indicate segment 2 of parent project `a01Hs00001ocUa0IAE`; this shape is
still accepted on load and normalised to the current explicit-segment-columns model above. There is
no more separate stage that strips the suffix — `load_project_info()` does it at load time.

---

## Transformer Modules

All transformer modules expose a single function:

```python
def transform(df: pd.DataFrame, project_metadata: dict) -> tuple[pd.DataFrame, dict]:
    ...
    return df_transformed, stats_dict
```

`stats_dict` is recorded in the queue and the ingestion report. It always includes `rows_before_transformation`, `rows_after_transformation`, and counters for skipped rows.

### `mod_halo.py` — HALO (Rubric-based Audit)

Processes exports from the HALO admin tool. Input files contain one row per audited job with binary rubric factor columns.

**Transformation steps:**
1. Maps info columns (rater ID, auditor ID, job ID, date, vendor tag, workflow, manual score) using either explicit `info_columns` overrides or a set of known fallback column names.
2. Validates and normalises dates (`convert_tricky_date`) and IDs (`id_format_check`).
3. Auto-generates the rubric — if not declared in `module_config`, the transformer uses a heuristic that reads rows with a single non-zero rubric column and bootstraps the penalty by back-computing deduction ÷ factor, then propagates through multi-column rows.
4. Keeps only audited jobs (non-empty `vendor_tag`). A job is correct when `vendor_tag == "Approved"`.
5. Unpivots rubric columns to long format: one row per (job, rubric entry).
6. Adds `rubric_penalty` and `rubric_score = factor × (−penalty)`.

**Output columns:** `workflow`, `job_date`, `rater_id`, `auditor_id`, `job_id`, `job_correct`, `job_manual_score`, `rubric`, `factor`, `rubric_penalty`, `rubric_score`

### `mod_generic.py` — Generic (Audit / Multi-Review / Outcome)

A flexible transformer controlled entirely by `module_config`. Handles four sub-methodologies:

| `quality_methodology` | `data_structure` | Description |
|---|---|---|
| `"audit"` | `"pivoted"` | One rater column + one auditor column per label. Computes TP/FP/TN/FN. |
| `"multi"` | `"pivoted"` | One rater column per label, no auditor. |
| `"multi"` | `"unpivoted"` | Long format with a label column and a response column. |
| `"outcome"` | *(N/A)* | Single binary outcome column per job (pass/fail). |

For audit projects with `auditor_column_type = "agreement"` or `"disagreement"`, the rater response is synthesised from the auditor's boolean answer rather than read from a separate column.

### `mod_uqd.py` / `mod_cvs.py` / `mod_gala.py`

Domain-specific transformers for the UQD, CVS, and GALA data sources respectively. Each handles the idiosyncratic column layout of its source system and maps data to the common intermediate schema. (A `mod_spotcheck.py` existed here historically; the SPOTCHECK module was removed in 2026-08 — no active or deprecated project used it — see [dsl-reference.md](dsl-reference.md#module-spotcheck--removed-2026-08).)

### Ad-hoc (`ADHOC`)

Setting `"module": "ADHOC"` in the DSL instructs the dispatcher to dynamically import `pipeline_lib/project_transformers/mod_<pipeline_project_id>_<Codename>.py`. This allows fully custom transformation logic for one-off projects without modifying shared code.

---

## Eval Table Schema (formerly "Universal Quality V2" / UQv2)

All transformed data is mapped to the following canonical schema before being written as the eval
parquet (`*_ql-eval.parquet`, level 0 of the QL ladder — see `CLAUDE.md`). The authoritative,
always-current list is `EVAL_DTYPES` in `pipeline_lib/config.py`; the table below covers the core
columns common to every transformer, but is not exhaustive (it omits the objective/market columns
frozen in from the objective cache at transform time, and a few pass-through masterfile fields —
see `EVAL_DTYPES` for those):

| Column | Description |
|---|---|
| `mercury_project_id` | Mercury Project ID (the Pipeline Project ID without the segment suffix) |
| `segment` | Segment number extracted from the Pipeline Project ID (default `"0"`) |
| `pipeline_project_id` | Pipeline Project ID: the full `<mercury>-<segment>` id, as used everywhere in the pipeline |
| `reporting_week` | Friday of the data delivery week |
| `content_week` | Friday of the week the job was performed |
| `rating_queue_id` / `rating_queue_name` | Queue the rater worked in (declared per-transformer; the objective resolver's signal) |
| `audit_queue_name` | Where the audit happened (kept for reference; NOT the QL "workflow" level, which is the masterfile segment) |
| `job_date` | Date the job was submitted (ISO `YYYY-MM-DD`) |
| `rater_id` | Contributor ID |
| `auditor_id` | Auditor/QA reviewer ID |
| `job_id` | Task/job identifier |
| `job_override_score` | Job-level score that overrides the label-derived score when present (HALO/GALA: 1.0/0.0 from job outcome; AUDIT/MULTI/ORDM: rare manual override) |
| `job_manual_score` | Manual QA score normalised to 0–1 |
| `label` | Label name or rubric entry name |
| `rater_response` | Rater's answer for this label |
| `auditor_response` | Auditor's answer for this label |
| `is_label_correct` | Boolean correctness for this label row |
| `is_label_binary` | True if a binary positive value is defined for the label |
| `confusion_type` | `TP`, `FP`, `TN`, `FN`, or empty |
| `weight` | Label weight (default 1.0) |
| `rubric_credit` | Fractional partial-credit override for `labels_correct`/`weight_correct` in `fact_halo.sql`/`fact_audit.sql` (HALO rubric rows, or a UQD `multiselect_overlap_labels` label - see `transformer_utils.apply_multiselect_overlap`); NULL falls back to the plain `is_label_correct` boolean |
| `scoring_methodology` | `weighted_labels` or `rubric_penalty`, set after schema reindexing |

---

## Queue Management

Both queues are append-only CSV files. `FileLock` (30 s timeout using `.lock` files) prevents concurrent access.

### `snapshot_rawdata_folders.csv` — SnapshotManager

Each row represents the state of one project/week combination at one snapshot. New batches are appended with a monotonically increasing `snapshot_id`.

| Column | Description |
|---|---|
| `timestamp` | UTC ISO timestamp of the snapshot |
| `snapshot_id` | Auto-incremented integer batch ID |
| `project_id` / `project_name` | Pipeline Project ID (`<mercury>-<segment>`) / project name |
| `data_week` | Week-ending date |
| `folder_hash` | MD5 of folder contents (filename + size) |
| `has_any_data` | True if any CSV/Excel files exist |
| `has_weekly_data` | True if at least one file matches the filter and dataset type |
| `file_number` / `file_list` | Total files found and their metadata |
| `valid_files_number` / `valid_files_list` | Files that passed all filters |

### `transformation_queue.csv` — TransformationQueueManager

Each row represents one raw file to be transformed.

| Column | Description |
|---|---|
| `item_id` | Auto-incremented integer |
| `timestamp` | UTC ISO enqueue time |
| `snapshot_id` | Source snapshot batch |
| `project_id` / `project_name` | Pipeline Project ID (`<mercury>-<segment>`) / project name |
| `data_week` | Reporting week |
| `filename` | Raw file basename |
| `transform_status` | `enqueued` → `processing` → `transformed` or `failed` |
| `output_filenames` | JSON list of output Parquet filenames |
| `content_weeks` | JSON list of content weeks found in the data |

---

## OLAP Reports (removed)

The legacy report layer has been removed from the repo: `olap_sync.py`, `queryrun.py` (which
rendered parameterised SQL templates with DuckDB, using `SafeDict` so unknown placeholders were
left as-is instead of raising `KeyError`), and the ~30 per-base `smr-*`/`dmp-*`/`uqv2-*` SQL
templates it rendered are all gone. The report names below are kept only as a historical record of
what those templates produced.

**Important distinction (superseded 2026-08-06):** the `smr-*`/`dmp-*` strings used to also live on,
unrelated to the removed templates, as valid `aggregation_levels` dict keys in AGGREGATE (now
PREAGGREGATED) projects' DSL config, mapped to a legacy `agg-<level>` CSV output. That fallback path
has been **removed**: `source_grains`/`aggregation_levels` keys must now be one of the six QL levels
(`cfg.QL_LEVELS`) — a historical `smr-*`/`dmp-*`/`uqv2-*` key today raises a loud `ValueError` at
transform time instead of silently producing a legacy CSV. See
[dsl-reference.md](dsl-reference.md#module-preaggregated).

The current derivation path is `pipeline_lib/sql/levels/runner.py` — a **strict** renderer that
raises on unknown placeholders (the opposite of `SafeDict`'s permissive behaviour) — feeding the QL
table ladder described in `CLAUDE.md`.

### Report Types (historical)

| Report (removed) | Key metrics it produced |
|---|---|
| `smr-workflow` | Per-workflow: rater count, audited jobs, pass rate, F1, precision, recall, raters above target |
| `smr-rater-label` | Per-rater per-label: weighted label counts, accuracy, F1, precision, recall |
| `smr-job-label` | Per-job per-label confusion matrix |
| `smr-rubric-analysis` | HALO only: per-rubric entry F1, precision, recall, error counts |
| `smr-error-contribution` | Attribution of errors per error category |
| `dmp-job-incorrect` | Dump of all failed jobs with full label details |

---

## Data Validation

The pipeline silently drops rows that fail validation and records the counts in the ingestion report.

| Check | Logic |
|---|---|
| **Date validation** | `convert_tricky_date()` tries dateutil fuzzy parse → `pd.to_datetime` → Excel serial number. Returns `None` on failure. |
| **ID validation** | `id_format_check()` accepts only digit-only strings of **more than 10 digits**. Rejects exponential notation, short integers, and null values. |
| **Empty outcome** | If `discard_if_empty = true` in outcome methodology, rows with blank outcome column are dropped. |
| **Undefined is_correct** | Rows where the audit comparison yields `pd.NA` (e.g. auditor column was empty for an agreement-type label) are dropped. |

---

## Logging

Configured by `logging_config.py`. Writes to:

```
PIPELINE_ROOT_PATH/Pipeline_State/logs/pipeline.log
```

- Rotating file handler: 10 MB max size, 5 backups.
- Each module uses `logging.getLogger(__name__)`.
- Every run starts with one banner line (`Run started | host=... user=... python=... commit=<git sha>
  tree=clean|dirty mode=<CLI flags> ...`) and ends with `Iteration Ended (<elapsed>s)`. The scheduled
  runner's stdout/stderr is not visible to anyone, so the log file is the only shared observability:
  check the banner's `commit` first when a runner behaves like it is on stale code.
- Crashes are always logged: `main()` writes `Pipeline run crashed in stage '<stage>'` with the full
  traceback before re-raising (non-zero exit code preserved), and a `sys.excepthook` logs anything that
  escapes outside `main()`.
- Per-item fault isolation: an exception inside the transform of one queue item marks that item
  `transform_status = failed` with `transform_error = unhandled_exception` (plus `exception_type` /
  `exception_message` in `transform_info`) and the loop continues; the same holds for the QL stage
  (`ql_sync = failed`). One bad item never blocks the rest of the queue or the downstream stages.

Per-file ingestion reports (plain text) are written next to each raw file:

```
<rawfilename>_report_<YYYYMMDDHHMMSS>.txt
```

Old reports for the same raw file are deleted before a new one is written.

---

## SQL Client (Interactive Tool)

`sql_client.py` launches a Streamlit app for querying the transformed Parquet data interactively:

```bash
streamlit run sql_client.py
```

Features: project/base/week selector, SQL editor with `{input_path}` placeholder support, schema viewer, CSV download, and an automatic `LIMIT 1000` safeguard.

---

## Extending the Pipeline

### Adding a new standard project

1. Add a row to `project_master_list.xlsx` with a valid `_project_config` JSON.
2. Ensure the raw data folder exists under `RAWDATA_ROOT_PATH` or let the snapshot stage create it.
3. Run `python main.py --auto`.

### Adding a new transformer module

1. Create `pipeline_lib/project_transformers/mod_<name>.py` with a `transform(df, project_metadata)` function.
2. Add an entry to `STANDARD_DISPATCHER` in `dispatcher.py`.
3. Set `"module": "<NAME>"` in the project's DSL config.

### Adding an ad-hoc project transformer

1. Create `pipeline_lib/project_transformers/mod_<pipeline_project_id>_<Codename>.py`.
2. Set `"module": "ADHOC"` in the project's DSL config.

### Adding a new OLAP report

The legacy OLAP report layer (`olap_sync.py`, the per-base `smr-*`/`dmp-*` SQL templates,
`queryrun.py`) has been removed from the repo. New reporting output goes through the QL table
ladder instead — see the "SQL templates" section of `CLAUDE.md` for how the six `level_<level>.sql`
projections and the per-base `fact_<base>.sql` derivations are structured, and add to those rather
than reintroducing a standalone OLAP report.
