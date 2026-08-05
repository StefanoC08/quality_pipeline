# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A modular, incremental ETL pipeline (pure Python, no test suite, no build step) that ingests weekly raw
quality-evaluation exports from multiple platforms (HALO, GALA, UQD, CVS, ad-hoc), normalises them into
the canonical **eval table** (parquet; formerly "Universal Quality V2"/UQv2), derives the **QL table ladder** (six normalized
weekly tables at decreasing granularity, dual parquet+CSV output) via DuckDB, and triggers a Power BI
refresh. There is no historical backfill — only incremental forward processing.

**Transition state (2026-08)**: the legacy report layer (~30 per-base OLAP SQL templates, `olap_sync`,
`queryrun`/SafeDict, the legacy `Data_Transformed` parquet, CQR, SPOTCHECK) has been **removed from this
repo**. The old Power BI dashboard is frozen on the CSVs already written under `OLAP_Export/Export`; a
new dashboard is being built on the QL tables. The AGGREGATE path still writes its report CSVs into the
old `OLAP_Export` area until it is reworked to feed the QL ladder.

Full technical documentation — **read these before making non-trivial changes**:
- [docs/pipeline.md](docs/pipeline.md) — pipeline stages, schemas, queue formats, filesystem layout
  (predates the QL refactor in places; this file and docs/project-objective-plan.md win on conflict)
- [docs/project-objective-plan.md](docs/project-objective-plan.md) — design for the objective dimension
  and the QL ladder (see the amendment header for what changed vs the original 5-level design)
- [docs/dsl-reference.md](docs/dsl-reference.md) — formal spec for the `_project_config` JSON DSL
- [docs/dsl-authoring-guide.md](docs/dsl-authoring-guide.md) — step-by-step guide for a new project's DSL
- [docs/refactor-plan.md](docs/refactor-plan.md) — long-term plan (containerised v2, Postgres state).
  Partially superseded by the pragmatic QL refactor; still authoritative for the v2 direction.

## Running the pipeline

```bash
pip install -r requirements.txt

python main.py --auto            # full run: status-sync -> snapshot -> enqueue -> transform -> ql -> pbi
python main.py --auto --refresh-cache   # same, but refresh the lookup caches first
python main.py --cache-sync      # refresh the Mode-backed lookup caches (objective/target + queue lookup)
python main.py --snapshot        # scan raw folders, hash contents, record snapshot
python main.py --enqueue        # diff last two snapshots, push new/changed files to the transform queue
python main.py --transform       # transform all enqueued items (writes the eval parquet)
python main.py --ql              # materialise the QL level tables into Data_Tables (parquet + CSV)
python main.py --pbi             # trigger Power BI dataset refresh webhook
python main.py --project-sync    # sync Mercury project statuses -> masterfile (requires Excel + pywin32)
```
Cache refresh is **decoupled from the run** by design: a plain `--auto` works on the cached lookups
(printing their age) and never calls Mode for them; refresh happens only via `--cache-sync` /
`--refresh-cache`. The transform stage does NOT refresh the queue lookup cache anymore.
```bash
```

There is no test suite, linter, or build step configured. Sanity-check edits with
`python -c "import ast; ast.parse(open('path').read())"`, or run the relevant stage against real data
under `PIPELINE_ROOT_PATH`.

`.env` (resolved relative to the repo root, not the CWD; the legacy name
`folderpath.env.local` is still read as fallback) configures `RAWDATA_ROOT_PATH`,
`PIPELINE_ROOT_PATH`, and `PBI_REFRESH_WEBHOOK_URL`; optional overrides:
`PIPELINE_STATE_PATH`, `USE_PIPELINE_STATE`, `CACHE_DB_PATH`, `MODE_*` credentials. Treat
`PIPELINE_ROOT_PATH` as a live, SharePoint-synced tree (it backs the Power BI dashboard) — don't delete
or overwrite files under it without confirming with the user.

`sql_client.py` is a Streamlit app for ad-hoc DuckDB queries over the eval parquet:
```bash
streamlit run sql_client.py
```

## Architecture

Everything is driven by `project_master_list.xlsx` at the root of `PIPELINE_ROOT_PATH` (the
"Project List" sheet, rows with `_project_status` `Hidden`/`Deprecated` excluded; **one row per
project-segment** with explicit registry columns: `_mercury_project_id`, `_pipeline_segment`,
`_pipeline_segment_name`, `_pipeline_full_segment_id` = `<mercury>-<segment>`). The pipeline identity
(`project_id` everywhere in code/queues/filenames) is the **full segment id**, derived by
`load_project_info()` — which also accepts the legacy masterfile shape (old `_project_id` with
`n<digit>` suffixes) and normalises it to the same model. **The id format is a validated invariant**:
`<18-char alphanumeric mercury id>-<segment>`, always, segment 0 included — malformed rows are
excluded loudly at load (note: two real mercury ids start with `a0A`, not `a01`; the Salesforce
prefix varies and is not part of the invariant). `_project_target` no longer exists: targets come
from the objective cache. Raw data folders are named `<pipeline_project_id>_<clean_name>_<segment_name>`
(the `_raw_folder_name` column, Excel formula `=CONCAT($U2,"_",$AE2,"_",$T2)`); discovery is a plain
prefix match on `<pipeline_project_id>_`, with a loader warning for non-conforming names.
Each row's `_project_config` JSON cell (the DSL) tells the transform stage which files to pick up,
their shape, which transformer module to run, and how to interpret the data. There is no schema
validation on this JSON: a malformed config silently becomes `{}` and the project fails at transform
time.

**Pipeline stages** (`main.py` orchestrates; each independently runnable):
0. **Project status sync** (`project_lookup.sync_project_statuses`, `--auto` only, non-fatal) — pulls
   closed Mercury projects from Mode, flags them Deprecated in the masterfile via Excel COM and sets
   `Project End Date` (never overwriting a hand-set date), then reloads the in-memory registry so the
   deprecation takes effect in the same iteration (stage modules snapshot the masterfile at import time).
1. **Snapshot** (`rawdata_fetch.generate_rawdata_snapshot`) — hashes raw data folders, records changes.
2. **Enqueue** (`rawdata_fetch.compare_rawdata_snapshots`) — diffs the last two snapshots, pushes
   new/changed files into the transformation queue with status `enqueued`.
3. **Cache sync** (`main.cache_sync`: `objective_cache.objective_sync` + queue lookup refresh) — NOT
   part of a plain `--auto`: runs standalone (`--cache-sync`) or on request (`--auto --refresh-cache`).
   Mappings are frozen into the parquet at transform time from whatever the cache holds.
4. **Transform** (`transform_rawdata.transform_enqueued_items`) — loads each queued raw file, applies
   DSL pre-processing, dispatches to a `project_transformers/mod_*.py` module, **freezes
   `project_objective_id`/`project_objective_name`/`market` into the rows** (UNMAPPED when the cache
   doesn't resolve), writes the eval parquet, updates queue status.
5. **QL sync** (`ql_sync.ql_sync`) — derives the six QL tables per transformed item via DuckDB
   (`pipeline_lib/sql/levels/`), writes parquet + CSV under `Data_Tables`.
6. **Power BI refresh** (`powerbi.powerbi_refresh`) — POSTs to the webhook; skipped in `--auto` only if
   both the QL sync and the transform stage produced zero successes (a successful AGGREGATE transform
   writes its CSVs without the QL stage, so it alone triggers the refresh).

**The QL table ladder** (six levels, each computed independently from the post-consensus fact — never
from the previous level, because distinct counts are not additive):

| # | Level | File tag | Row key |
|---|---|---|---|
| 1 | label | `ql-label` | project, week, job_id, rater_id, label |
| 2 | job | `ql-job` | project, week, job_id, rater_id |
| 3 | contributor | `ql-contributor` | project, week, rater_id |
| 4 | objective (= market, 1:1) | `ql-objective` | project, week, project_objective_id |
| 5 | workflow (= **segment**) | `ql-workflow` | pipeline_project_id (= full segment id), week |
| 6 | project (cross-segment) | `ql-project` | mercury_project_id (frozen eval column), week |

Queue nomenclature (declared **by each transformer**, since the meaning depends on the dataset):
`rating_queue_id`/`rating_queue_name` = the queue the RATER worked in (UQD's `queue_*` columns, HALO's
"SRT Queue ID") — the objective resolver's signal; `audit_queue_name` = where the audit happened (HALO's
plain "Queue Name", historically called "workflow") — kept for reference. The DSL config keys
(`workflow_column`, `queue_id_column`, …) are unchanged; only the output column names moved. Both appear
as attributes at QL levels 0–2 and as `rating_queues_distinct`/`audit_queues_distinct` at coarser levels.
Naming traps: the QL "workflow" level is the **masterfile segment**, NOT `audit_queue_name`. Level 6 is
recomputed from all sibling segments on every item (idempotent overwrite; converges as segments arrive).

Output layout:
```
Data_Tables/parquet/<owner>/<week>/  <owner>_<week>_<label>_C<cw>_ql-eval.parquet   (level 0, transform output, parquet-only)
                                     <owner>_<week>_ql-<level>.parquet          (levels 1-6, --ql output)
Data_Tables/csv/    <owner>/<week>/  <owner>_<week>_ql-<level>.csv              <- Power BI reads csv/ only
AGGREGATE legacy CSVs land in the csv/ branch too (same structure, distinct filenames)
```
The eval table is "level 0" of the ladder — the highest-granularity table, kept parquet-only to save space
(`EVAL_PARQUET_DIR_PATH == QL_PARQUET_DIR_PATH`; the `*_ql-eval.parquet` / `*_ql-*.parquet` name patterns never
collide in the globs). `<owner_id>` = `pipeline_project_id` for levels 0–5, `mercury_project_id` for
`ql-project`.

**SQL templates** (`pipeline_lib/sql/levels/`): 4 per-base fact derivations (`fact_halo/multi/audit/
ordm.sql` — consensus, dedup and scoring live HERE, once) + `fact_job.sql` (job grain; `jobs_total`
counts *scorable* jobs) + 6 shared base-agnostic level projections (`level_<level>.sql`). `runner.py`
renders them with a **strict** renderer that raises on unknown placeholders, normalises the input schema
(pre-freezing parquet lacks the objective columns), and registers the objective cache as DuckDB views.
Score rule: job-based (`job_override_score`) with label fallback for halo/audit; label-based
(weighted) for multi/ordm. Targets are per-objective (cache C, masterfile `_project_target` fallback);
`is_above_target` is inclusive (>=) and NULL — never 0 — when no target resolves.

**Queue tracking**: `transformation_queue.csv` has a `ql_sync` column — `""` (ready once transformed),
`true`, `failed` (re-run via `TransformationQueueManager.reset_ql_sync`), `no_parquet`, `aggregate`
(pre-marked at transform time), `skipped_backfill`. The QL stage marks honestly: a failed derivation is
`failed`, not silently synced. **No-backfill decision**: QL tables start from newly transformed weeks;
at deploy run `python utils/ql_mark_backfill_skipped.py` once (pipeline stopped) so historical rows
don't flood the first `--ql` run. Recover specific weeks later with `reset_ql_sync(item_ids=...)`.
The `olap_sync` column persists in the file as inert history.

**Transformer modules** (`pipeline_lib/project_transformers/`) all expose:
```python
def transform(df: pd.DataFrame, project_metadata: dict) -> tuple[pd.DataFrame, dict]:
```
Routing in `dispatcher.py` via the DSL's `module` key:
- Named modules (`HALO`, `GENERIC`, `UQD`, `CVS`, `GALA`) via `STANDARD_DISPATCHER`.
- `"module": "ADHOC"` dynamically imports the project's dedicated module, resolved by
  `pipeline_utils.resolve_project_module()`: `mod_<pipeline_project_id>_<Codename>.py` with the
  full `<mercury>-<segment>` id (e.g. `mod_a01TR00000hKP4qYAG-1_Teapot.py`; bare
  `mod_<pipeline_project_id>.py` also accepted). The hyphen is fine because loading goes through
  `importlib`, which has no identifier restriction. More than one codename variant is an error.
  The same convention applies to `aggregate_transformers/` modules.
- `"module": "AGGREGATE"` (routed in `transform_rawdata.process_item()` *before* the dispatcher) is for
  projects with **no granular data**: `aggregate_engine.py` re-globs the weekly raw folder per
  `module_config.aggregation_levels[<level>].file_pattern` and hands the data to the project's reshape
  module (in `project_transformers/`, contract `generate_report(level, ...)`). Two output paths by
  level key: a key in `QL_LEVELS` means the module's output IS a real QL table, written via
  `ql_sync.write_ql_table` into the ladder (e.g. Teapot: qa-report tab → `ql-contributor`, Overview
  tab → `ql-objective`); any other key keeps the legacy path (`agg-<level>` CSV in the csv/ branch).
  Queue items stay pre-marked `ql_sync="aggregate"` (no eval parquet either way).
- `mod_generic.py` is the flexible workhorse — prefer extending its DSL options over adding a module.

All transformer output is reindexed to the fixed `EVAL_DTYPES` schema (`pipeline_lib/config.py`).
When adding an eval column it must be added there with an explicit dtype, never left to inference
(absent columns otherwise infer float64-all-NaN and break multi-file DuckDB reads).

**Objective/target lookup cache** (`objective_cache.py`): six Mode-sourced mappings (project→objectives
registry, srt→cta, cta→assignments, queue→objective, market↔objective 1:1, objective→target) in a local
SQLite file at `.cache/objective_cache.sqlite` (override `CACHE_DB_PATH`; deliberately NOT under the
SharePoint-synced `PIPELINE_ROOT_PATH`). All-or-nothing refresh (tmp file + swap); lookups never hit
Mode; unresolved → first-class `UNMAPPED` bucket. **Cache tables are keyed by `mercury_project_id`**
(the warehouse doesn't know the pipeline's segments); every entry point accepts the pipeline id and
derives the mercury id (`_mercury_of`). 4 of the 6 queries are real and validated (registry from
`dim_project_objective`, srt→cta from `quality_flow.dim_client_tool_account_sl`, assignments from
`quality_flow.best_cp_sl`, quality targets from `dtl_project_objective_target`); queue→objective and
market↔objective are still `<<FILL IN>>`. Contributor resolution is the **`ObjectiveResolver`
black box** — input `(project, rater_id, queue_name)`, waterfall `queue → single_objective →
contributor → unmapped_*` — fast (per-project dicts loaded once + memoisation, ~700k res/sec, zero SQL
per row) and transparent (each resolution names its rule; `objective_rule_<rule>` counters land in the
ingestion report). Resolver instances are cached per (project, db-mtime), so a cache refresh
invalidates them automatically. **The Mode queries live in `pipeline_lib/sql/mode/`** (one `.sql` per
cache table, alias contract documented in its README) and are still `<<FILL IN>>` placeholders — until
the real SQL is dropped into those files, the refresh skips with a warning and everything resolves
UNMAPPED (the ladder works before and after; resolution flips to real objectives on newly transformed
weeks). No code change is needed to activate them. DataFrame helpers
(`contributor_map_df`/`market_map_df`/`target_map_df`) feed the QL runner's DuckDB views.

**Mode Analytics client** (`mode_client.py`): THE single Mode implementation — `queue_lookup.py`,
`project_lookup.py` and `objective_cache.py` are thin users (SQL + caching only, zero REST plumbing).
One report token and one set of credentials for the whole pipeline, from `.env`:
`MODE_REPORT_TOKEN`, `MODE_USERNAME`, `MODE_PASSWORD` (the report needs ≥6 query slots — the objective
cache uses indexes 0–5; the two lookups use slot 0). All disk-backed lookups are in-memory black boxes:
queue maps and objective resolvers load once per file version (mtime-keyed) and serve pure-hash lookups
(~1M+/sec), transparently invalidated when the underlying cache file is rewritten.

**Roots and folder layout**: `PIPELINE_ROOT_PATH` = `c:\quality_pipeline` (a junction into the
SharePoint "Quality Pipeline" library) containing only `project_master_list.xlsx`, `Data_Tables/`
and `Pipeline_State/{queues,cache,logs}`. `RAWDATA_ROOT_PATH` = `c:\quality_raw_data` (rebuilt tree
with the new folder naming; the snapshot stage scaffolds project/week folders from `raw_folder_name`).
`USE_PIPELINE_STATE` defaults to `1` (new layout); set it to `0` only to run against an old-style
tree like the frozen `c:\dashboard` (state in `OLAP_Export/`+`Data_Process/`, old masterfile name).
The old trees are frozen history, not written anymore. A missing snapshot file at the active path
restarts the snapshot lineage at id 1 and re-enqueues everything the raw tree contains.

`utils/` contains one-off / ad-hoc scripts used for manual maintenance — not part of the regular run
path. Files with the **`TOFIX_` prefix are known-broken after the refactor**
(`utils/TOFIX_map_workflow_label.py`, `sql/TOFIX_query_map_info.py`: they read the frozen legacy
parquet and maintain the workflow_map mechanism superseded by the objective cache) — fix or retire
before relying on them.

## Non-obvious invariants and gotchas

**`START_DATE_DEFAULT` gates all processing**: `config.py` hardcodes `"2025-07-01"` as the earliest
allowed date, regardless of a project's `project_start_date`.

**Objective freezing is transform-time**: `project_objective_id`/`market` are written once into the
eval rows. Re-reading the past requires an explicit backfill (re-transform). At QL time the frozen
column wins; the cache is only a fallback for pre-freezing parquet (read as NULL via the runner's
schema-normalising input view — `union_by_name` alone does NOT add columns no file has). A frozen
`UNMAPPED` stays UNMAPPED.

**`dataset_type: "ANY"` skips header validation**: reserved sentinel for AGGREGATE projects; a wrong
file matching `files_filter` sails through to the transformer.

**Excel sheet selection in `load_df_from_filepath()`**: tries a sheet named `spotcheck_data` (historic
name, kept for compatibility), silently falling back to `sheet[0]`. Passing `sheet_name`
(`module_config.sheet_name` for AGGREGATE) makes the named sheet mandatory.

**Atomic parquet writes**: `.tmp` + `os.replace()` everywhere (eval and QL) so DuckDB multi-file reads
never see a partially-written file.

**Excel COM required for masterfile updates**: `project_lookup.py --project-sync` uses openpyxl
(read-only) then win32com (save) — openpyxl corrupts Excel's external data connections on save.
Requires pywin32 + Excel on the machine.

**`TransformationQueueManager.pop()` has no "processing" marker**: two concurrent `--transform` runs
can process the same file twice. Don't run concurrent transforms against the same queue.

**`FileLock` doesn't clean up on crash**: next run busy-waits the full 30s timeout; delete the stale
`.lock` manually.

**`id_format_check()` rejects Excel-auto-formatted IDs**: any job/rater/auditor ID containing `e`/`E`
(scientific notation) is discarded. Check raw exports if rows silently drop.

**`pipeline_utils.load_csv_file()` is two-pass**: strict C-engine (UTF-8, then Latin-1) with a
permissive Python-engine fallback (`escapechar='\\'`) that can silently mis-read quoted-comma headers.

**`mod_generic.py` boolean coercion is implicit**: `0 → False`, non-zero → True; `"agree"/"correct"` →
True, `"disagree"/"incorrect"` → False; unexpected values become `pd.NA` (counted missing, not errored).

**Ingestion-report drop counters are matched by name prefix**: `transform_rawdata.generate_report()`
folds any transformer counter named `skipped_*`/`discarded_*`/`rows_skipped_*` into the input→output
funnel; rows dropped without a matching counter are flagged "unaccounted (silent filters)". When adding
a row filter to a transformer, emit a prefixed counter or the drop is invisible. Reports are written
NEXT TO the raw files under `RAWDATA_ROOT_PATH` (`<rawfile>_report_<ts>.txt`).

**QL score semantics**: `score_label` = `weight_correct/weight_total` (weighted), `score_job` =
`jobs_correct/jobs_total` (scorable jobs only), `score` = COALESCE(job, label) for halo/audit,
label-based for multi/ordm. A multi/ordm label with no consensus stays in `ql-label` with
`labels_total = 0`; a job with no determined labels has `jobs_total = 0` but still counts in
`jobs_distinct`.
