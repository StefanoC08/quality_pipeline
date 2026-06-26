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
   if no OLAP sync succeeded.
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
