# Quality Pipeline — Technical Documentation

> **AGGIORNAMENTO 2026-08 (refactor QL)** — parti di questo documento sono superate. Le fonti che
> vincono su questo file in caso di conflitto: `CLAUDE.md` e `docs/project-objective-plan.md`
> (riquadro di aggiornamento in testa). In sintesi:
> - Il layer report legacy è stato **rimosso**: niente più `olap_sync.py`, `sql/queryrun.py`, i ~30
>   template `smr-*`/`uqv2-*`/`dmp-*`, il parquet legacy in `Data_Transformed/` (congelato, non più
>   scritto), CQR e SPOTCHECK. I CSV già scritti in `OLAP_Export/Export` restano per il dashboard
>   attuale (congelato); solo i progetti AGGREGATE continuano a scriverci.
> - Il nuovo output è la **scala QL**: 6 tabelle settimanali (label, job, contributor,
>   objective=market, workflow=segment, project) derivate dalla tabella **eval** (ex "UQv2", ora
>   livello 0 della scala, solo parquet, file `*_ql-eval.parquet`) via `pipeline_lib/sql/levels/`,
>   scritte in doppio formato sotto `Data_Tables/{parquet,csv}/`.
> - **Registro e root nuovi (2026-08-05)**: `PIPELINE_ROOT_PATH=c:\quality_pipeline` (junction
>   SharePoint) con `project_master_list.xlsx` alla radice (segment espliciti,
>   `pipeline_full_segment_id` = `<mercury>-<seg>`, niente `_project_target`);
>   `RAWDATA_ROOT_PATH=c:\quality_raw_data` (cartelle `<mercury>-<seg>_<nome_pulito>_<segment_name>`,
>   cioè prefisso = pipeline_project_id; formato id validato dal loader, righe malformate escluse).
>   Moduli dedicati: `mod_<pipeline_project_id>_<Codename>.py` (trattino ok, si carica via importlib).
>   Gli alberi vecchi (c:\dashboard, c:\rawdata) sono storia congelata.
> - Stage: `--auto` = snapshot → enqueue → objective-sync → transform → **ql** → pbi. La coda usa la
>   colonna `ql_sync`.
> - Nuove aree sotto `PIPELINE_ROOT`: `Data_Tables/` e `Pipeline_State/{queues,cache,logs}`
>   (attiva con `USE_PIPELINE_STATE=1` dopo aver copiato i file di stato — vedi il docstring di
>   `pipeline_lib/config.py` per la procedura di migrazione).
> - Correzioni a questo documento: il log è in `Data_Process/pipeline.log` (non `Data_Process/logs/`),
>   il default del `segment` per progetti senza suffisso è `"0"` (non `"1"`).

## Overview

The Quality Pipeline is a modular, incremental ETL system that ingests raw quality-evaluation data (audits, multi-reviews, rubric-based assessments), transforms it into the standardized UQv2 schema and derives the QL level tables (parquet + CSV) for Power BI consumption.

The pipeline is driven entirely by a central project registry (`project_masterfile.xlsx`) and a JSON-based DSL embedded within it that instructs each transformation module how to read and normalise every project's raw data. See [dsl-reference.md](dsl-reference.md) for the full DSL specification.

---

## Directory Layout

```
quality_pipeline/
├── main.py                              # CLI entry point
├── sql_client.py                        # Interactive DuckDB/Streamlit query tool
├── requirements.txt
├── folderpath.env.local                 # Runtime paths and webhook URL
│
├── pipeline_lib/
│   ├── config.py                        # Central configuration (paths, schemas)
│   ├── logging_config.py                # Rotating file logger
│   ├── pipeline_utils.py                # Shared utilities
│   ├── queues.py                        # CSV-backed queue managers
│   ├── rawdata_fetch.py                 # Snapshot generation and comparison
│   ├── transform_rawdata.py             # Transformation orchestration (+ objective freezing)
│   ├── ql_sync.py                       # QL level-table materialisation (Data_Tables)
│   ├── objective_cache.py               # Objective/market/target cache: durable CSVs on SharePoint,
│   │                                     # derived local SQLite mirror (see CLAUDE.md)
│   ├── mode_client.py                   # Canonical Mode Analytics REST client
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
│   │   └── mod_<project_id>.py          # Ad-hoc per-project transformers (ADHOC module)
│   │
│   └── sql/
│       ├── TOFIX_query_map_info.py      # (broken by the refactor) reads the frozen legacy parquet
│       ├── mode/                        # Mode Analytics queries for the objective cache (A/B/C)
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
RAWDATA_ROOT_PATH/
└── <project_id>_<project_full_name>/
    ├── WE 2025.01.10/
    │   ├── rawdata_file.csv
    │   └── rawdata_file_report_20250110120000.txt   ← auto-generated ingestion report
    ├── WE 2025.01.17/
    └── ...
```

- Folders are named `WE YYYY.MM.DD` where the date is the **Friday** (week-ending date).
- The pipeline creates missing week folders automatically during the snapshot stage.
- Files containing `notused` in their name are always skipped.

### Pipeline Working Directory (`PIPELINE_ROOT_PATH`)

```
PIPELINE_ROOT_PATH/
├── Data_Process/
│   ├── transformation_queue.csv         ← transformation job queue
│   └── logs/
│       └── pipeline.log
│
├── Data_Transformed/
│   └── <project_id>/
│       └── <YYYY-MM-DD>/
│           ├── <project_id>_<week>_<label>_<base_code>_<content_week>.parquet   ← legacy output
│           └── <project_id>_<week>_<label>_<content_week>_UQv2.parquet          ← UQv2 output
│
├── UniversalQualityV2/
│   └── <project_id>/
│       └── <YYYY-MM-DD>/
│
└── OLAP_Export/
    ├── project_masterfile.xlsx
    ├── snapshot_rawdata_folders.csv
    └── Export/
        └── <project_id>/
            └── <YYYY-MM-DD>/
                ├── <project_id>_<week>_<base>_smr-workflow.csv
                ├── <project_id>_<week>_<base>_smr-rater-label.csv
                ├── <project_id>_<week>_<base>_smr-job-label.csv
                ├── <project_id>_<week>_<base>_smr-error-contribution.csv
                ├── <project_id>_<week>_<base>_smr-rubric-analysis.csv   ← HALO only
                └── <project_id>_<week>_<base>_dmp-job-incorrect.csv
```

### CQR Output (`CQR_ROOT_PATH`)

See `cqr.py` (not documented here).

Parquet filename components:
- `base_code`: single letter — `H` (halo), `M` (multi), `A` (audit)
- `content_week`: `YYYYMMDD` format of the week-ending Friday of the actual job dates

### CQR Output (`CQR_ROOT_PATH`)

```
CQR_ROOT_PATH/
└── cqr_<YYYY-MM-DD>.xlsx
```

---

## Pipeline Stages

> Stages 1–5 are documented here. The CQR stage (`cqr.py`) is not covered in this document.

### Stage 1 — Snapshot (`--snapshot`)

**Entry point:** `rawdata_fetch.generate_rawdata_snapshot()`

For every project in `project_masterfile.xlsx`, and for every week-ending date in the project's active range, the stage:

1. Builds the expected week folder path (`WE YYYY.MM.DD`).
2. Computes a fast MD5 hash of the folder's contents (filename + size of each CSV/Excel file).
3. Compares the hash against the previous snapshot. If unchanged, copies the prior state with no I/O.
4. If changed, scans the folder: filters files by the project's `files_filter` regex, validates their dataset type against the declared `dataset_type`, and records each file's hash.
5. Appends one row per project/week to `snapshot_rawdata_folders.csv` with a new auto-incremented `snapshot_id`.

**Key output:** A new snapshot batch in `snapshot_rawdata_folders.csv`.

The `SnapshotManager` uses file locking (`.lock` files, 30 s timeout) to prevent concurrent writes.

---

### Stage 2 — Enqueue (`--enqueue`)

**Entry point:** `rawdata_fetch.compare_rawdata_snapshots()`

Compares the two most recent snapshots (by `snapshot_id`) to identify files that are new or whose hash has changed:

1. Right-joins the current snapshot onto the previous one by `(project_id, data_week)`.
2. For each row where `folder_hash_prev != folder_hash_curr`, calls `compare_files_list()` to find files whose hash does not appear in the previous snapshot.
3. Pushes each new file as an item into `transformation_queue.csv` with status `enqueued`.

If no previous snapshot exists, all files with valid data are enqueued.

**Key output:** New rows in `transformation_queue.csv` with `transform_status = "enqueued"`.

---

### Stage 3 — Transform (`--transform`)

**Entry point:** `transform_rawdata.transform_enqueued_items()`

For every `enqueued` item in `transformation_queue.csv`:

1. Loads project metadata (including the DSL `project_config` JSON) from `project_masterfile.xlsx`.
2. Loads the raw file with `load_df_from_filepath()` — tries strict CSV parsing first, falls back to permissive parser, then Excel.
3. Loads optional enrichment files if declared in `module_config`:
   - `workflow_map` → a roster CSV mapping rater IDs to market codes.
   - `email_srt_map` → a CSV mapping email addresses to SRT contributor IDs.
4. Runs pre-processing (column renaming, string replacements, regex replacements) defined in `module_config`.
5. Dispatches the dataframe to the correct transformer module via `dispatcher.process_dataframe()`.
6. Runs post-processing: maps rater IDs to workflow/market codes if a roster was loaded.
7. Computes `content_week` (Friday of the week of each job date).
8. Saves one Parquet file per unique `content_week` in the output folder (both legacy and UQv2 formats).
9. Updates `transformation_queue.csv` with `transform_status = "transformed"` and records output filenames and content weeks.
10. Writes a plain-text ingestion report (`.txt`) next to the raw file.

**Key output:** Parquet files under `Data_Transformed/` and `UniversalQualityV2/`.

**Exception — `module: "AGGREGATE"` projects:** these have no granular data and never produce
UQv2 Parquet. `process_item()` branches before step 2 above and routes to
`aggregate_engine.process_aggregate_item()`, which re-globs the project's weekly raw folder for
each `file_pattern` declared in `module_config.aggregation_levels`, hands the concatenated
result to the project's `pipeline_lib/aggregate_transformers/mod_<project_id>.py`, and writes
the resulting OLAP report CSVs (`smr-workflow.csv`, `smr-rater-label.csv`, etc.) directly —
skipping the dispatcher, UQv2 conversion, and Parquet output entirely. The queue item is marked
`transform_status = "transformed"` and `olap_sync = "true"` in the same step, so Stage 4 (OLAP
sync) never runs its SQL queries for these items. Because the engine concatenates all files
matching a `file_pattern` into one frame (dropping the source filename), a module whose workflow
identity lives only in the filename — one file per workflow per week — re-globs the weekly folder
itself and emits one row per file (see `mod_a01TR00000hKP4qYAGn1.py`). See
[dsl-reference.md](dsl-reference.md#module-aggregate) for the DSL contract.

---

### Stage 4 — OLAP Sync (`--olap`)

**Entry point:** `olap_sync.olap_sync()`

For every item in `transformation_queue.csv` with `transform_status = "transformed"` and empty `olap_sync`:

1. Resolves the project's `target` (quality threshold, 0–1) and `base` (`halo`, `multi`, or `audit`).
2. Runs up to six DuckDB queries against the transformed Parquet files — one per report type.
3. Saves each query result as a CSV file in `OLAP_Export/Export/<project_id>/<week>/`.
4. Marks the queue item `olap_sync = true`.

The `smr-rubric-analysis` report is only generated for `base = "halo"` projects.

**Key output:** CSV reports under `OLAP_Export/Export/`.

---

### Stage 5 — Power BI Refresh (`--pbi`)

**Entry point:** `powerbi.powerbi_refresh()`

Sends a POST request to the webhook URL configured in `PBI_REFRESH_WEBHOOK_URL`. In `--auto` mode this stage is skipped if the OLAP sync produced zero successful updates.

---

## Running the Pipeline

```bash
# Full automated run (all stages in order)
python main.py --auto

# Run individual stages
python main.py --snapshot
python main.py --enqueue
python main.py --transform
python main.py --olap
python main.py --pbi
```

In `--auto` mode, Power BI refresh is only executed if at least one OLAP sync succeeded.

---

## Configuration

### `folderpath.env.local`

```env
RAWDATA_ROOT_PATH=C:\rawdata
PIPELINE_ROOT_PATH=C:\dashboard
PBI_REFRESH_WEBHOOK_URL=https://...
```

### `config.py` — Key Settings

| Constant | Purpose |
|---|---|
| `START_DATE_DEFAULT` | No data before this date is ever processed (`2025-07-01`) |
| `OUTPUT_LEGACY` | `1` = write legacy Parquet; `0` = skip |
| `OUTPUT_UQV2` | `1` = write UQv2 Parquet; `0` = skip |
| `DATASET_HEADER` | Maps dataset type names to their required column sets |
| `UQ_V2_DTYPES` | Column order and fixed dtype for Universal Quality V2 Parquet output |
| `PBI_REFRESH_WEBHOOK` | Power BI dataset refresh webhook URL (loaded from env) |

---

## Project Masterfile

`project_masterfile.xlsx` is the central registry. The pipeline reads the **"Project List"** sheet and filters out rows with `_project_status` of `"Hidden"` or `"Deprecated"`.

Every column used by the pipeline is prefixed with `_`; the prefix is stripped at load time.

| Column | Type | Description |
|---|---|---|
| `_project_id` | string | Salesforce project ID (unique key) |
| `_project_name` | string | Human-readable project name |
| `_project_codename` | string | Short internal identifier |
| `_project_status` | string | `"Active"`, `"Hidden"`, or `"Deprecated"` |
| `_project_is_active` | boolean | Controls folder hash calculation |
| `_project_start_date` | date | Earliest week to process (clamped to `START_DATE_DEFAULT`) |
| `_project_end_date` | date | Latest week to process (null = ongoing) |
| `_project_target` | number/string | Quality threshold, e.g. `0.85` or `"85%"` |
| `_project_methodology` | string | Human label, e.g. `"Audits"`, `"Multi-Review"` |
| `_project_metric` | string | `"agreement"` or `"accuracy"` — controls CQR column |
| `_project_base` | string | `"halo"`, `"multi"`, or `"audit"` — controls output paths and SQL queries |
| `_raw_folder_name` | string | Name of the raw data folder under `RAWDATA_ROOT_PATH` |
| `_project_config` | JSON string | **DSL configuration** — see [dsl-reference.md](dsl-reference.md) |

**Segment notation.** A project ID ending with `n<digit>` (e.g. `a01Hs00001ocUa0IAEn2`) indicates segment 2 of the parent project `a01Hs00001ocUa0IAE`. The CQR stage strips the suffix and records the segment number separately.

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

### `mod_uqd.py` / `mod_cvs.py` / `mod_gala.py` / `mod_spotcheck.py`

Domain-specific transformers for the UQD, CVS, GALA, and Spotcheck data sources respectively. Each handles the idiosyncratic column layout of its source system and maps data to the common intermediate schema.

### Ad-hoc (`ADHOC`)

Setting `"module": "ADHOC"` in the DSL instructs the dispatcher to dynamically import `pipeline_lib/project_transformers/mod_<project_id>.py`. This allows fully custom transformation logic for one-off projects without modifying shared code.

---

## Universal Quality V2 (UQv2) Schema

All transformed data is mapped to the following canonical schema before being written as `_UQv2.parquet`:

| Column | Description |
|---|---|
| `mercury_project_id` | Parent project ID (stripped of segment suffix) |
| `segment` | Segment number extracted from project ID (default `"1"`) |
| `pipeline_project_id` | Original project ID as used in the pipeline |
| `reporting_week` | Friday of the data delivery week |
| `content_week` | Friday of the week the job was performed |
| `workflow` | Queue / market / workflow identifier |
| `job_date` | Date the job was submitted (ISO `YYYY-MM-DD`) |
| `rater_id` | Contributor ID |
| `auditor_id` | Auditor/QA reviewer ID |
| `job_id` | Task/job identifier |
| `job_override_score` | Job-level score that overrides the label-derived score when present (HALO/GALA: 1.0/0.0 from job outcome; AUDIT/MULTI/ORDM: rare manual override) |
| `job_manual_score` | Manual QA score normalised to 0–1 |
| `label` | Label name or rubric entry name |
| `rater_response` | Rater's answer for this label |
| `auditor_response` | Auditor's answer for this label |
| `is_correct` | Boolean correctness for this label row |
| `is_label_binary` | True if a binary positive value is defined for the label |
| `confusion_type` | `TP`, `FP`, `TN`, `FN`, or empty |
| `weight` | Label weight (default 1.0) |
| `rubric_credit` | Rubric score contribution (HALO only) |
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
| `project_id` / `project_name` | Project identifiers |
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
| `project_id` / `project_name` | Project identifiers |
| `data_week` | Reporting week |
| `filename` | Raw file basename |
| `transform_status` | `enqueued` → `processing` → `transformed` or `failed` |
| `output_filenames` | JSON list of output Parquet filenames |
| `content_weeks` | JSON list of content weeks found in the data |
| `olap_sync` | Empty until OLAP is generated, then `true` |

---

## OLAP Reports

Reports are generated by `queryrun.py`, which renders parameterised SQL templates with DuckDB. Template placeholders:

| Placeholder | Value |
|---|---|
| `{input_path}` | Glob path to the week's Parquet files |
| `{project_id}` | Project ID string |
| `{reporting_week}` | ISO week-ending date string |
| `{target}` | Float quality threshold |
| `{base}` | `"halo"`, `"multi"`, or `"audit"` |

SQL templates use `SafeDict` so that unknown placeholders are left as-is rather than raising a `KeyError`.

### Report Types

| Report | Key metrics |
|---|---|
| `smr-workflow` | Per-workflow: rater count, audited jobs, pass rate, F1, precision, recall, raters above target |
| `smr-rater-label` | Per-rater per-label: weighted label counts, accuracy, F1, precision, recall |
| `smr-job-label` | Per-job per-label confusion matrix |
| `smr-rubric-analysis` | HALO only: per-rubric entry F1, precision, recall, error counts |
| `smr-error-contribution` | Attribution of errors per error category |
| `dmp-job-incorrect` | Dump of all failed jobs with full label details |

All queries deduplicate rows by `(project_id, job_id, rater_id, parent_label)` using `ROW_NUMBER()`.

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
PIPELINE_ROOT_PATH/Data_Process/logs/pipeline.log
```

- Rotating file handler: 10 MB max size, 5 backups.
- Each module uses `logging.getLogger(__name__)`.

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

1. Add a row to `project_masterfile.xlsx` with a valid `_project_config` JSON.
2. Ensure the raw data folder exists under `RAWDATA_ROOT_PATH` or let the snapshot stage create it.
3. Run `python main.py --auto`.

### Adding a new transformer module

1. Create `pipeline_lib/project_transformers/mod_<name>.py` with a `transform(df, project_metadata)` function.
2. Add an entry to `STANDARD_DISPATCHER` in `dispatcher.py`.
3. Set `"module": "<NAME>"` in the project's DSL config.

### Adding an ad-hoc project transformer

1. Create `pipeline_lib/project_transformers/mod_<project_id>.py`.
2. Set `"module": "ADHOC"` in the project's DSL config.

### Adding a new OLAP report

1. Write `pipeline_lib/sql/<report_name>_<base>.sql` with the standard template placeholders.
2. Add the report name to the loop in `olap_sync.generate_olap_reports()`.
