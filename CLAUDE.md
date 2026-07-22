# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A modular, incremental ETL pipeline (pure Python, no test suite, no build step) that ingests weekly raw
quality-evaluation exports from multiple platforms (HALO, GALA, UQD, CVS, Spotcheck, ad-hoc), normalises
them into a canonical "Universal Quality V2" Parquet schema, generates OLAP CSV reports via DuckDB, and
triggers a Power BI refresh. There is no historical backfill — only incremental forward processing.

Full technical documentation already exists and should be treated as authoritative — **read these before
making non-trivial changes**:
- [docs/pipeline.md](docs/pipeline.md) — pipeline stages, schemas, queue formats, filesystem layout
- [docs/dsl-reference.md](docs/dsl-reference.md) — formal spec for the `_project_config` JSON DSL
- [docs/dsl-authoring-guide.md](docs/dsl-authoring-guide.md) — step-by-step guide for writing a new project's DSL config
- [docs/refactor-plan.md](docs/refactor-plan.md) — agreed forward plan (containerised v2, Postgres state, CQR and
  SPOTCHECK deprecation). Not yet implemented — consult it before structural changes so new work doesn't fight
  the planned direction.

## Running the pipeline

```bash
pip install -r requirements.txt

python main.py --auto         # full run: snapshot -> enqueue -> transform -> olap -> pbi -> cqr
python main.py --snapshot     # scan raw folders, hash contents, record snapshot
python main.py --enqueue      # diff last two snapshots, push new/changed files to the transform queue
python main.py --transform    # transform all enqueued items
python main.py --olap         # generate OLAP CSV reports from transformed Parquet
python main.py --pbi          # trigger Power BI dataset refresh webhook
python main.py --cqr [--week YYYY-MM-DD]   # build the Contributor Quality Report
python main.py --project-sync # sync Mercury project statuses → masterfile (requires Excel + pywin32)
```

There is no test suite, linter, or build step configured — there's nothing to run beyond `python main.py`
and ad-hoc scripts. Sanity-check edits to a module with `python -c "import ast; ast.parse(open('path').read())"`
when a full run isn't practical, or run the relevant stage against real data under `PIPELINE_ROOT_PATH`.

`folderpath.env.local` configures `RAWDATA_ROOT_PATH`, `PIPELINE_ROOT_PATH`, `CQR_ROOT_PATH`, and
`PBI_REFRESH_WEBHOOK_URL`. Treat `PIPELINE_ROOT_PATH` as a live, shared working tree (it backs an active
Power BI dashboard) — don't delete or overwrite files under it without confirming with the user.

`sql_client.py` is a Streamlit app for ad-hoc DuckDB queries over the transformed Parquet:
```bash
streamlit run sql_client.py
```

## Architecture

Everything is driven by `project_masterfile.xlsx` (the "Project List" sheet, rows with `_project_status`
`Hidden`/`Deprecated` excluded). Each project row carries a `_project_config` JSON cell — the DSL — that
tells the transform stage which files to pick up, what shape they have, which transformer module to run,
and how to interpret the data. There is no schema validation on this JSON: a malformed config silently
becomes `{}` and the project fails at transform time rather than at config-write time.

**Pipeline stages** (`main.py` orchestrates; each stage is independently runnable):
1. **Snapshot** (`rawdata_fetch.generate_rawdata_snapshot`) — hashes raw data folders, records changes in
   `snapshot_rawdata_folders.csv`.
2. **Enqueue** (`rawdata_fetch.compare_rawdata_snapshots`) — diffs the last two snapshots, pushes new/changed
   files into `transformation_queue.csv` with status `enqueued`.
3. **Transform** (`transform_rawdata.transform_enqueued_items`) — loads each queued raw file, applies DSL
   pre-processing, dispatches to a `project_transformers/mod_*.py` module, writes Parquet (legacy +
   UQv2 formats), updates queue status to `transformed`.
4. **OLAP sync** (`olap_sync.olap_sync`) — runs parameterised DuckDB SQL templates from `pipeline_lib/sql/`
   against the transformed Parquet, writes CSV reports per project/week.
5. **Power BI refresh** (`powerbi.powerbi_refresh`) — POSTs to the configured webhook; skipped in `--auto`
   only if *both* the OLAP sync and the transform stage produced zero successes (a successful AGGREGATE
   transform writes reports without any OLAP sync, so it alone triggers the refresh).
6. **CQR** (`cqr.cqr`) — builds the cross-project Contributor Quality Report.

Both queue CSVs (`snapshot_rawdata_folders.csv`, `transformation_queue.csv`) are append-only and protected
by `FileLock` (30s timeout, `.lock` files) — don't hand-edit them while the pipeline might be running.

**Transformer modules** (`pipeline_lib/project_transformers/`) all expose a single entry point:
```python
def transform(df: pd.DataFrame, project_metadata: dict) -> tuple[pd.DataFrame, dict]:
```
Routing happens in `dispatcher.py` via the DSL's `module` key:
- Named modules (`HALO`, `GENERIC`, `UQD`, `CVS`, `GALA`, `SPOTCHECK`) go through `STANDARD_DISPATCHER`.
- `"module": "ADHOC"` dynamically imports `mod_<project_id>.py` for one-off, fully custom logic — use this
  instead of bending `mod_generic.py` for a single project's quirks.
- `"module": "AGGREGATE"` (routed in `transform_rawdata.process_item()` *before* the dispatcher) is for
  projects with **no granular data** — only externally pre-aggregated metrics. `aggregate_engine.py` re-globs
  the weekly raw folder per `module_config.aggregation_levels[<level>].file_pattern`, hands the concatenation
  to `pipeline_lib/aggregate_transformers/mod_<project_id>.py` (contract:
  `generate_report(level, combined_df, weekdatestr, project_metadata) -> pd.DataFrame`), and writes the OLAP
  report CSVs directly — no UQv2, no Parquet, no DuckDB. The queue item gets `olap_sync="true"` at transform
  time so stage 4 skips it. Each re-run **overwrites** the CSVs over whatever files currently match — as daily
  files arrive the aggregate converges; there is no partial/pending state. Output naming is identical to the
  SQL-driven reports, so CQR/Power BI consume them unchanged.
- `mod_generic.py` is the flexible workhorse: driven entirely by `module_config`, it covers audit
  (pivoted), multi-review (pivoted/unpivoted), and outcome/pass-fail methodologies without code changes —
  prefer extending its DSL options over adding a new module.

All transformer output gets reindexed to the fixed `UQ_V2_DTYPES` schema (`pipeline_lib/config.py`) before
being written as `_UQv2.parquet`. This fixed dtype map exists because absent columns otherwise infer as
`float64`-all-NaN in one module's output and conflict with string/bool dtypes from another, breaking
multi-file DuckDB reads — when adding a new UQv2 column, it must be added to `UQ_V2_DTYPES` with an
explicit dtype, not left to inference.

**SQL templates** (`pipeline_lib/sql/`) are named `<report>_<base>.sql` where `base` is `halo`/`multi`/
`audit`/`ordm` (matches `_project_base` / `BASE_CODE_MAP` in `config.py`). They're rendered by
`queryrun.py` using `SafeDict`, so unknown `{placeholder}` tokens are left as literal text rather than
raising `KeyError` — a typo'd placeholder fails silently as bad SQL, not as a Python exception. Adding a
new report type means adding one `.sql` file per `base` plus a line in `olap_sync.generate_olap_reports()`.

`utils/` contains one-off / ad-hoc scripts (`tmp_*.py`, backfill/migration helpers) used for manual
maintenance against the live pipeline data — not part of the regular run path.

## Non-obvious invariants and gotchas

**`START_DATE_DEFAULT` gates all processing**: `config.py` hardcodes `"2025-07-01"` as the earliest
allowed date. Data before this date is silently ignored regardless of a project's `project_start_date`
— update this constant if you need to process older data.

**Dual parquet output by default**: `transform_rawdata.py` writes both a legacy parquet (`DATA_TRANSFORMED_DIR_PATH`)
and a UQv2 parquet (`UQV2_DIR_PATH`) for every transformed file. Both `OUTPUT_LEGACY` and `OUTPUT_UQV2`
default to `1`. Disabling one requires changing these flags. The queue records the path of whichever was
written last. `AGGREGATE` projects are the exception: they never write parquet at all.

**`dataset_type: "ANY"` skips header validation**: `pipeline_utils.check_dataset_type()` short-circuits to
`True` for the reserved sentinel `"ANY"` — meant for `AGGREGATE` projects whose pre-aggregated source files
match none of the `DATASET_HEADER` shapes in `config.py`. It disables shape checking entirely, so a wrong
file that matches the `files_filter` will sail through to the transformer.

**Excel sheet selection in `load_df_from_filepath()`**: by default it tries a sheet named `spotcheck_data`,
silently falling back to `sheet[0]`. Passing `sheet_name` (exposed as `module_config.sheet_name` for
`AGGREGATE`) makes the named sheet mandatory — a missing sheet raises instead of falling back.

**Atomic parquet writes**: Parquets are written to a `.tmp` file then `os.replace()`'d to the final path,
so DuckDB multi-file reads never see a partially-written file.

**Excel COM required for masterfile updates**: `project_lookup.py --project-sync` uses two passes —
`openpyxl` (read-only, resolves formulas) then `win32com` (saves) — because openpyxl corrupts Excel's
external data connections on save. This requires `pywin32` and a running Excel installation on the machine.

**`TransformationQueueManager.pop()` has no "processing" marker**: Claiming an enqueued item doesn't
mark it in-flight. If two processes run `--transform` concurrently, they can transform the same file
twice. Don't run concurrent transforms against the same queue.

**`FileLock` doesn't clean up on crash**: If the pipeline dies while holding a lock, the next run
busy-waits the full 30-second timeout before proceeding. A stale `.lock` file can be deleted manually.

**`id_format_check()` rejects Excel-auto-formatted IDs**: `transformer_utils.py` discards any job/rater/
auditor ID that contains `e` or `E` (e.g., `1E+10` from Excel scientific notation). Check raw exports if
rows are silently dropped after transform.

**`pipeline_utils.load_csv_file()` is two-pass**: Tries strict C-engine with UTF-8 then Latin-1 encoding,
then falls back to a permissive Python engine with `escapechar='\\'` if the strict read fails. CSV files
with quoted-comma headers or backslash escapes in data will silently pass with the permissive reader —
the result may still be wrong if headers have `\"` or `//` patterns (flagged as suspicious in logs).

**`mod_generic.py` boolean coercion is implicit**: Numeric columns are coerced as `0 → False`,
`non-zero → True`. String tokens like `"agree"`, `"correct"`, `"with"` map to `True`; `"disagree"`,
`"incorrect"`, `"against"` map to `False`. Unexpected source values become `pd.NA` and the row is
counted as missing, not errored.

**OLAP report set per project** (generated by `olap_sync.generate_olap_reports()`):
- `smr-workflow`, `smr-rater-label`, `smr-job-label`, `smr-error-contribution` — 4 base variants each
- `smr-rubric-analysis` — Halo base only
- `dmp-job-incorrect` — 4 base variants
- `uqv2-quality-rater`, `uqv2-quality-rater-job` — 4 base variants each

**CQR targets previous Friday by default**: `cqr.cqr(week=None)` computes the prior week's Friday.
It reads `smr-rater-label` CSVs from the OLAP export directory, prepends `'` to rater IDs (preserves
leading zeros in Excel), splits project IDs on the regex `r'n[0-9]$'` to extract segment suffixes,
aggregates by week/project/segment/rater, and writes `cqr_{week_ending}.xlsx` to `CQR_ROOT_PATH`.

**`reset_olap_sync()`** on `TransformationQueueManager` clears the `olap_sync` column back to `""` so
already-transformed items are re-queued for OLAP regeneration. Pass `item_ids=None` to reset all rows.
Use this when SQL templates change and you need to regenerate reports from existing parquets without
re-transforming raw data.
