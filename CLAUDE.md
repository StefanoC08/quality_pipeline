# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A modular, incremental ETL pipeline (pure Python, no test suite, no build step) that ingests weekly raw
quality-evaluation exports from multiple platforms (HALO, GALA, UQD, CVS, ad-hoc), normalises them into
the canonical **eval table** (parquet; formerly "Universal Quality V2"/UQv2), derives the **QL table ladder** (six normalized
weekly tables at decreasing granularity, dual parquet+CSV output) via DuckDB, and triggers a Power BI
refresh. There is no historical backfill — only incremental forward processing.

**Mercury cutover (2026-11-16) — read this first.** Mercury is deprecated. Contributor resolution is
now **SRT id → market** on the Falcon tables (`pipeline_lib/lookups/market_resolution.py`), never →
project objective: the Falcon roster (`combined_rosters`) is the source of truth, the rating queue and
the DSL `market_signal` disambiguate. The objective grain of the QL ladder (`ql-objective`, `ql-stream`
and their label twins) is **keyed by market**; `project_objective_id`/`project_objective_name` survive
only as INFORMATIONAL columns (the Mercury PO of the rater's roster row, NULL/'UNMAPPED' when
absent/ambiguous). Quality targets are per (project, market): Falcon targets (srt_ops target export) → DSL
`objective_targets` → frozen Mercury backup. The Mercury objective cache (`objective_cache.py`) is no
longer refreshed: it stays as a static snapshot for project names and the old-parquet fallback. Stage 0
(project status sync) is disabled. Wherever a section below still describes the Mercury
objective resolver / per-objective targets, this paragraph and the "Market resolution" section win.

**Transition state (2026-08)**: the legacy report layer (~30 per-base OLAP SQL templates, `olap_sync`,
`queryrun`/SafeDict, the legacy `Data_Transformed` parquet, CQR, SPOTCHECK) has been **removed from this
repo**, and so has the temporary `smr-*`/`uqv2-quality-rater` bridge that kept feeding the old, frozen
Power BI dashboard, the `USE_PIPELINE_STATE` toggle, and the frozen `c:\dashboard` tree
(`OLAP_Export/`, `Data_Process/`, `Data_Transformed/`, `UniversalQualityV2/`) it pointed at — the old
dashboard no longer receives new data and a new one is being built on the QL tables instead. The
PREAGGREGATED path (legacy DSL name "AGGREGATE") writes exclusively into the QL ladder — the legacy
`agg-<level>` CSV output has been removed.

Full technical documentation — **read these before making non-trivial changes**:
- [docs/pipeline.md](docs/pipeline.md) — pipeline stages, schemas, queue formats, filesystem layout
  (predates the QL refactor in places; this file and docs/project-objective-plan.md win on conflict)
- [docs/project-objective-plan.md](docs/project-objective-plan.md) — design for the objective dimension
  and the QL ladder (see the amendment header for what changed vs the original 5-level design)
- [docs/objective-resolution.md](docs/objective-resolution.md) — how an SRT id / rating queue resolves
  to a project objective: Mercury sources, cache tables, the full rule cascade, worked examples
- [docs/dsl-reference.md](docs/dsl-reference.md) — formal spec for the `_project_config` JSON DSL
- [docs/dsl-authoring-guide.md](docs/dsl-authoring-guide.md) — step-by-step guide for a new project's DSL
- [docs/refactor-plan.md](docs/refactor-plan.md) — long-term plan (containerised v2, Postgres state).
  Partially superseded by the pragmatic QL refactor; still authoritative for the v2 direction.

## Running the pipeline

```bash
pip install -r requirements.txt

python main.py --auto            # full run: snapshot -> enqueue -> transform -> ql -> pbi -> intake push
python main.py --auto --refresh-cache   # same, but refresh the lookup caches first
python main.py --cache-sync      # refresh the Mode-backed lookup caches (objective/target + queue lookup)
python main.py --snapshot        # scan raw folders, hash contents, record snapshot
python main.py --enqueue        # diff last two snapshots, push new/changed files to the transform queue
python main.py --transform       # transform all enqueued items (writes the eval parquet)
python main.py --ql              # materialise the QL level tables into Data_Tables (parquet + CSV)
python main.py --pbi             # trigger Power BI dataset refresh webhook
python main.py --project-sync    # sync Mercury project statuses -> masterfile (requires Excel + pywin32)
python main.py --intake-push     # upload the changed segment-weeks' raw files to Quality Intake (v2)
```
Cache refresh is **decoupled from the run** by design: a plain `--auto` works on the cached lookups
(printing their age) and never calls Mode for them; refresh happens only via `--cache-sync` /
`--refresh-cache`. The transform stage does NOT refresh the queue lookup cache anymore. A plain
`--auto` does call `objective_cache.ensure_local_cache()` first, though — no Mode round-trip, just
rebuilding the local SQLite mirror of the objective cache from its durable SharePoint CSVs if needed
(see the objective/target lookup cache section below).
```bash
```

There is no test suite, linter, or build step configured. Sanity-check edits with
`python -c "import ast; ast.parse(open('path').read())"`, or run the relevant stage against real data
under `PIPELINE_ROOT_PATH`.

`.env` (resolved relative to the repo root, not the CWD) configures `RAWDATA_ROOT_PATH`,
`PIPELINE_ROOT_PATH`, and `PBI_REFRESH_WEBHOOK_URL`; optional overrides:
`PIPELINE_STATE_PATH`, `CACHE_DB_PATH`, `MODE_*` credentials, `INTAKE_API_TOKEN` (enables the
Intake upload stage; `INTAKE_API_BASE_URL`, `INTAKE_PUSH_MAX_SECONDS` optional). Treat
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
from the objective cache (plus the DSL `objective_targets` fallback, see below).
Raw data folders are named `<pipeline_project_id>_<clean_name>_<segment_name>`
(the `_raw_folder_name` column, Excel formula `=CONCAT($U2,"_",$AE2,"_",$T2)`); discovery is a plain
prefix match on `<pipeline_project_id>_`, with a loader warning for non-conforming names.
Each row's `_project_config` JSON cell (the DSL) tells the transform stage which files to pick up,
their shape, which transformer module to run, and how to interpret the data. There is no schema
validation on this JSON: a malformed config silently becomes `{}` and the project fails at transform
time.

**Pipeline stages** (`main.py` orchestrates; each independently runnable):
0. **Project status sync** — **DISABLED in `--auto` since the Mercury cutover (2026-11-16)**: project
   deprecation is manual in the masterfile. `--project-sync` still runs
   `project_lookup.sync_project_statuses` explicitly (Mercury closed projects → Deprecated + `Project
   End Date` via Excel COM) while Mercury stays queryable.
1. **Snapshot** (`rawdata_fetch.generate_rawdata_snapshot`) — hashes raw data folders, records changes.
2. **Enqueue** (`rawdata_fetch.compare_rawdata_snapshots`) — diffs the last two snapshots, pushes
   new/changed files into the transformation queue with status `enqueued`.
3. **Cache sync** (`main.cache_sync`: `market_resolution.refresh_cache` (Falcon roster, queue→market,
   programs, quality targets) + queue lookup refresh) — NOT part of a plain `--auto`: runs standalone
   (`--cache-sync`) or on request (`--auto --refresh-cache`). Markets are frozen into the parquet at
   transform time from whatever the cache holds. A plain `--auto` instead calls
   `market_resolution.ensure_local_cache()` (local copy of the durable SharePoint CSVs, verified
   against their manifest) and `objective_cache.ensure_local_cache()` (static Mercury snapshot) —
   never a Mode call.
4. **Transform** (`transform_rawdata.transform_enqueued_items`) — loads each queued raw file, applies
   DSL pre-processing, dispatches to a `project_transformers/mod_*.py` module, **freezes `market`
   (Falcon, 'UNMAPPED' when unresolved) + `market_rule`/`market_overridden`/`market_signal` and the
   informational `project_objective_id`/`project_objective_name` into the rows**
   (`apply_objective_mapping`, historical name), writes the eval parquet, updates queue status.
5. **QL sync** (`ql_sync.ql_sync`) — derives the six QL tables per transformed item via DuckDB
   (`pipeline_lib/sql/levels/`), writes parquet + CSV under `Data_Tables`.
6. **Power BI refresh** (`powerbi.powerbi_refresh`) — POSTs to the webhook; skipped in `--auto` only if
   both the QL sync and the transform stage produced zero successes (a successful PREAGGREGATED
   transform writes its QL tables directly, without the `--ql` stage, so it alone triggers the refresh).
7. **Quality Intake upload** (`pipeline_lib/intake/push.intake_push`, `--intake-push`, last stage of
   `--auto` before the snapshot cleanup) — only while v1 and v2 run in parallel (v2 ADRs 0050/0053).
   Best effort: never fails the run; disabled without `INTAKE_API_TOKEN`, which must belong to an
   Intake admin.
   - Scope: the segment-weeks whose snapshot folder hash changed since the snapshot it processed
     last time (`intake_push_state.json`), plus pending retries, for weeks from 2026-10-02.
     Nothing is sent for the past.
   - Mapping: v1 id → QPL id via `pipeline_lib/intake/legacy_segment_ids.csv`, a copy of v2's
     fixed mapping.
   - Payload: the files Intake lacks under the same name and size, zipped and sent as
     `source=legacy` with run. There is no v1 filter: zero-byte and no-data files go too, and
     v2's checks stand on their own.
   - Left out: v1 artifacts, `notused`, hidden files, subfolders, and what the API refuses
     outright.
   - Never: deletions, weeks with a no-data declaration, weeks holding manual Intake uploads.
   - Tracking: `intake_push_attempts.csv` and `intake_push_files.csv` (v2 state per file) in
     `Pipeline_State/queues/`. Details are in docs/pipeline.md "Stage 6".

**The QL table ladder** (six levels, each computed independently from the post-consensus fact — never
from the previous level, because distinct counts are not additive):

| # | Level | File tag | Row key |
|---|---|---|---|
| 1 | label | `ql-label` | project, week, job_id, rater_id, label |
| 2 | job | `ql-job` | project, week, job_id, rater_id |
| 3 | contributor | `ql-contributor` | project, week, rater_id |
| 4 | objective (= market) | `ql-objective` | project, week, **market** (PO informational since 2026-11-16) |
| 5 | workflow (= **segment**) | `ql-workflow` | pipeline_project_id (= full segment id), week |
| 6 | project (cross-segment) | `ql-project` | mercury_project_id (frozen eval column), week |

**`ql-stream`** (2026-08, file tag `ql-stream`, row key project/week/`rating_queue_name`/
`project_objective_id`) is a seventh table, **not** part of the numbered 1–6 ladder above: it is a
rollup by rating queue **and** project_objective (PO), parallel to `ql-contributor` (rollup by rater)
and `ql-objective` (rollup by objective) rather than another rung between them, with PO **kept in the
key** (unlike `ql-contributor`/`ql-objective`, this is a genuinely new cut, not a coarsening of either).
It exists because project_objective and rating_queue have no fixed hierarchy — a queue can serve
several POs and a PO can be fed by several queues (verified on a real project: shared "training"
queues used by every language-PO, production queues each split across 2+ POs) — so neither a scalar
queue column on `ql-objective` nor an in-place explode of its rows is viable (see
`pipeline_lib/sql/levels/level_stream.sql`'s header comment for the full reasoning). It answers the
narrow need of a genuine per-PO drill-down within a specific queue, which `ql-objective` cannot (it has
no queue at all). Expect materially more rows than `ql-objective` for the same project/week — a queue
shared by several POs (or a PO fed by several queues) fragments apart here on purpose (Chive's
assignment catalog alone has 90 distinct (queue, PO) pairs, most without rated activity in any given
week). `market`/`market_overridden` are carried as informational columns (safe: PO→market is a
verified n:1 function, so they never re-split a group here). Its target panel needs no MAX/SUM-across-
POs rollup (unlike `ql-workflow`) since PO is already the key — same shape as `ql-objective`'s own
target panel, just additionally scoped to one queue. It lives in `cfg.QL_SQL_ONLY_LEVELS`, deliberately
excluded from `cfg.QL_LEVELS` (the chain `preaggregated_engine.build_ladder()` walks and generically
rolls up) — not because PREAGGREGATED projects can never have queue data, but because the generic
rollup can never derive a real per-queue split for **any** engine (PO↔queue is many-to-many, not a
coarsening). On the eval/SQL path it is always computed via `pipeline_lib/sql/levels/`, and when the
transformer emits no rating queue at all the rows simply carry `rating_queue_name` NULL (the GROUP BY
collapses the NULL queue into one group per PO, so the table equals `ql-objective` plus two NULL queue
columns — this is the case for about a third of live eval projects). **Every project has a `ql-stream`
(2026-09)**: a PREAGGREGATED module MAY **declare** "stream" directly through its own `source_grains`
if its raw source carries that grain — `build_ladder()` accepts a declared `QL_SQL_ONLY_LEVELS` member
as-is (`data_origin="preaggregated"`), never derives or rolls up from one generically, and never uses
one as a rollup source for the standard chain; when "stream" is NOT declared, `build_ladder()` writes
the same degenerate queue-less cut the SQL path would (`derive_stream_from_objective()`: one row per
produced `objective` row, `rating_queue_id`/`rating_queue_name` NULL, every measure copied verbatim —
no summing, no recompute — `data_origin="preaggregated_rollup"`). `utils/ql_backfill_stream.py`
creates the missing historical `ql-stream` files from the already-written `ql-objective` parquet the
same way (dry-run by default, `--apply` to write). `cfg.ALL_QL_LEVELS` =
`QL_LEVELS + QL_SQL_ONLY_LEVELS` is the validation domain for `source_grains` and what the SQL runner
(`runner.IMPLEMENTED_LEVELS`, `ql_sync.PER_ITEM_LEVELS`) uses.

**The label ladder** (2026-09, `cfg.QL_LABEL_LEVELS` = `contributor_label`/`objective_label`/
`workflow_label`/`project_label`, file tags `ql-contributor-label`/`ql-objective-label`/
`ql-workflow-label`/`ql-project-label`) is a second coarsening chain parallel to levels 3–6 with
`label` added to every key — one row per (rater, label), (PO, label), (segment, label), (mercury
project, label) — for projects that need per-label scores per rater/market (the Churchill
double-review feeds, where every "question" is a label). `ql-label` (level 1, job×rater×label) is the
shared base of both chains and is not repeated. Three rules, fixed by design and mirrored in
`level_*_label.sql` and `preaggregated_engine`: **`jobs_total`/`jobs_correct` are always NULL** in
these tables (a job spans several labels — summing a per-label job counter double counts; the columns
are kept as typed NULLs so the column set stays parallel to the twin), so **`score` is label-based
for every base** (the halo/audit `COALESCE(score_job, score_label)` collapses to `score_label`,
`accuracy == score_label`); **no target panel** (targets are per-objective, never per-label); and the
two chains never feed each other (standard levels are not collapsed from label ones, nor vice versa).
SQL path: always computed from the fact, `ql-project-label` from the same cross-segment union as
`ql-project` (`cfg.QL_PROJECT_GRAIN_LEVELS` = both mercury-grain levels; `write_ql_table` treats them
alike — mercury owner folder, no `segment_name`). PREAGGREGATED path: `build_ladder()` walks the label
chain with the same rules as the standard one (declared grain wins, `CASCADE_LEVELS_HANDLED` offer,
generic `_rollup()` — label→objective→workflow→project IS a real coarsening, unlike stream); a module
that declares **no** label grain gets the degenerate `label` NULL copy of each standard level it
produced (`derive_label_level_from_twin()`, `cfg.QL_LABEL_TWIN`, panel copied verbatim, origin
`preaggregated_rollup`) so every project carries the same table set; a module that declares **any**
label grain gets no degenerate rows (finer undeclared label levels stay absent). The three Churchill
modules declare `contributor_label` and `project_label` — same files as `contributor`/`project`, so
the DSL `source_grains` lists them with the same `file_pattern` — with `weight_* == labels_*` so the
label-chain rollup works natively, no job fallback. Structured Description (2026-10) reads ALL four
grains from the single latest audit `*rater_stats_last_7_days_*` file (base `audit`): per-label
counters use the IMPLIED denominator `round(Count/Fraction)` — the file's `Fraction:` columns are NOT
`Count/with_audit`, each label has its own smaller evaluated denominator — and the label tables carry
an extra PM-facing `label="all"` row (the job summary, excluded from the non-label grains'
`labels_*`/score, where it feeds `jobs_*` instead). **DSL `module_config.project_measures_verbatim`
(2026-11; a module attribute `PROJECT_MEASURES_VERBATIM` until 2026-11-18, now ignored with a warning)**:
a list of levels (among `objective`/`workflow`/`objective_label`/`workflow_label`, validated by
`parse_project_measures_verbatim()` — invalid value or undeclared `project`/`project_label` grain
fails the item; edit it with `utils/masterfile_set_dsl_key.py --key module_config.project_measures_verbatim`) — after the
cascade, `build_ladder()` (`_overlay_project_measures()`) replaces those levels' measures
(`VERBATIM_MEASURE_COLUMNS`: counters + metric panel; label levels matched by label, `jobs_*` kept
NULL) with the DECLARED `project`/`project_label` figures, keeping identity, `contributors_active` and
the target panel from the rollup; overlaid levels get `data_origin="preaggregated"`. Done before the
stream derivation, so `ql-stream`/`ql-stream-label` follow. Skipped when the project has sibling
segments; an objective grain spanning >1 market keeps its rollup (warning). All three Churchill
DSLs declare all four levels (single market each): the client's project-wide figure is the truth, and the
per-rater rollup never reproduces it (Structured: `round(Count/Fraction)` is only approximate, the
client's Fraction isn't always Count/denominator; Media / Price and Availability: daily per-rater
rows vs the weekly overall_stats total). **`ql-stream-label`** (`stream_label`, in
`cfg.QL_SQL_ONLY_LEVELS` next to `stream`, `level_stream_label.sql`) is stream's label twin — key
(queue, PO, label), same label-ladder rules — and inherits stream's declare-only status (no
coarsening chain reaches it); when a PREAGGREGATED module doesn't declare it, `build_ladder()` writes
the cut the SQL path would produce: from `objective_label` with the queue NULL if the module has real
label rows, else from `stream` with the label NULL (`derive_stream_label()`). Backfill:
`utils/ql_backfill_label_ladder.py` (SQL for eval owners, degenerate for PREAGGREGATED ones,
`stream_label` included; dry-run default).

(A sibling table, `ql-queue` — keyed `(rating_queue_name, market)`, PO deliberately excluded and
consolidated by market instead — existed from 2026-08 until it was removed once `ql-stream` was judged
to cover the queue-drilldown need on its own; see git history for `level_queue.sql` if that
market-consolidated rollup is ever needed again.)

Queue nomenclature (declared **by each transformer**, since the meaning depends on the dataset):
`rating_queue_id`/`rating_queue_name` = the queue the RATER worked in (UQD's `queue_*` columns, HALO's
"SRT Queue ID") — the objective resolver's signal; `audit_queue_name` = where the audit happened (HALO's
plain "Queue Name", historically called "workflow") — kept for reference. The DSL config keys
(`workflow_column`, `queue_id_column`, …) are unchanged; only the output column names moved. Both appear
as attributes at QL levels 0–2 and as `rating_queues_distinct`/`audit_queues_distinct` at coarser levels.
Naming traps: the QL "workflow" level is the **masterfile segment**, NOT `audit_queue_name`. Level 6 is
recomputed from all sibling segments on every item (idempotent overwrite; converges as segments arrive).

`ql_sync.write_ql_table` — the single write path for both the SQL levels and the PREAGGREGATED path
(e.g. Teapot) — injects `project_name` and (levels 1–5 only) `segment_name` right after the id column,
resolved at **QL time**, never frozen into eval. `project_name` prefers Mode's project registry cache
table (`objective_cache.lookup_project_name`); the masterfile's `_project_name` column is only a
fallback while that query is unvalidated or the cache doesn't have the project. `segment_name` comes
from the masterfile only (`_pipeline_segment_name` — it doesn't exist at the `ql-project` grain). An
owner missing from the masterfile (e.g. deprecated after transform) still gets `project_name` from the
Mode cache when possible; `segment_name` is NA with a warning in that case (no fallback source exists).
Every level 1–6 table also carries a trailing `data_origin` column (`"eval"` for the SQL/DuckDB path —
the only value `process_ql_item` ever passes — `"preaggregated"`/`"preaggregated_rollup"` for the
PREAGGREGATED engine's declared-vs-rolled-up levels; see that section below), appended as the last
column by `write_ql_table` itself.

Output layout:
```
Data_Tables/parquet/<owner>/<week>/  <owner>_<week>_<label>_C<cw>_ql-eval.parquet   (level 0, transform output, parquet-only)
                                     <owner>_<week>_ql-<level>.parquet          (levels 1-6, --ql output)
Data_Tables/csv/    <owner>/<week>/  <owner>_<week>_ql-<level>.csv              <- Power BI reads csv/ only
```
PREAGGREGATED projects (Teapot, Churchill, …) write into this exact same layout via
`ql_sync.write_ql_table` — there is no separate legacy CSV naming for them anymore (the old
`agg-<level>` tag is gone; `data_origin` distinguishes their rows from the SQL path's instead).
The eval table is "level 0" of the ladder — the highest-granularity table, kept parquet-only to save space
(`EVAL_PARQUET_DIR_PATH == QL_PARQUET_DIR_PATH`; the `*_ql-eval.parquet` / `*_ql-*.parquet` name patterns never
collide in the globs). `<owner_id>` = `pipeline_project_id` for levels 0–5, `mercury_project_id` for
`ql-project`. `ql-stream` writes into this same layout (`<owner>_<week>_ql-stream.parquet`/`.csv`,
`<owner_id>` = `pipeline_project_id`) for every project: PREAGGREGATED ones get the queue-less cut of
their `ql-objective` unless the module declares "stream" itself via `source_grains` (see above). The
label ladder follows the same layout with tags `ql-contributor-label`/`ql-objective-label`/
`ql-workflow-label`/`ql-stream-label` (`<owner_id>` = `pipeline_project_id`) and `ql-project-label`
(`<owner_id>` = `mercury_project_id`, next to `ql-project`). The tag is `ql_sync.level_tag(level)`
(`ql-` + level with `_`→`-`); anchor any downstream file pattern to the full tag (`_ql-label\.csv$`
vs `_ql-contributor-label\.csv$`, `_ql-project\.csv$` vs `_ql-project-label\.csv$`).

**SQL templates** (`pipeline_lib/sql/levels/`): 4 per-base fact derivations (`fact_halo/multi/audit/
ordm.sql` — consensus, dedup and scoring live HERE, once) + `fact_job.sql` (job grain; `jobs_total`
counts *scorable* jobs) + 6 shared base-agnostic level projections (`level_<level>.sql`). The
(job, rater, label) dedup is **deterministic** (2026-11-17): `ROW_NUMBER()` orders by most recent
`job_date`/`content_week`, then every column the fact reads — before that fix it had no `ORDER BY` and
the counters of projects with conflicting duplicates changed run to run on the same parquet. `runner.py`
renders them with a **strict** renderer that raises on unknown placeholders, normalises the input schema
(pre-freezing parquet lacks the objective columns), and registers the objective cache as DuckDB views.
Score rule: job-based (`job_override_score`) with label fallback for halo/audit; label-based
(weighted) for multi/ordm — this is the fallback rule `score` uses when `pipeline_metric` is
blank/unrecognised (see "QL score semantics" below for the primary-metric selection). Targets
are per market (`target_map` view = `market_resolution.target_map_df`: Falcon → DSL `objective_targets`
→ Mercury backup; `runner.run_levels(target_project_ids=...)` lets ql-project cover every sibling
segment); `is_above_target` is inclusive (>=) and NULL — never 0 — when no target resolves.

**Queue tracking**: `transformation_queue.csv` has a `ql_sync` column — `""` (ready once transformed),
`true`, `failed` (re-run via `TransformationQueueManager.reset_ql_sync`), `no_parquet`, `aggregate`
(pre-marked at transform time), `skipped_backfill`. The QL stage marks honestly: a failed derivation is
`failed`, not silently synced. **No-backfill decision**: QL tables start from newly transformed weeks;
at deploy run `python utils/ql_mark_backfill_skipped.py` once (pipeline stopped) so historical rows
don't flood the first `--ql` run. Recover specific weeks later with `reset_ql_sync(item_ids=...)`.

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
  The same convention applies to PREAGGREGATED reshape modules — one folder
  (`project_transformers/`), two contracts (`transform()` for ADHOC, `generate_report()` below for
  PREAGGREGATED); there is no separate `aggregate_transformers/` package.
- `"module": "PREAGGREGATED"` (the legacy DSL value `"AGGREGATE"` is canonicalised to this in
  `transform_rawdata.process_item()`, *before* the dispatcher, so every log line downstream only ever
  deals with the current name) is for projects with **no granular data**: `preaggregated_engine.py`
  (formerly `aggregate_engine.py`) re-globs the weekly raw folder per each level in
  `module_config.source_grains[<level>].file_pattern` (fallback: the legacy key `aggregation_levels`,
  same shape — still what Teapot's masterfile row actually declares) and hands the data to the
  project's reshape module (in `project_transformers/`, contract `generate_report(level, combined_df,
  weekdatestr, project_metadata)`). Every declared level MUST be one of `cfg.ALL_QL_LEVELS` (standard chain, `stream`, label ladder) — an unknown
  key is now a loud, item-failing `ValueError` (the old legacy-CSV fallback for non-QL keys is gone).
  The engine then cascades the declared level(s) up the rest of the ladder itself
  (`preaggregated_engine.build_ladder()`): a level coarser than what's declared is derived — first
  offered to the module via the `CASCADE_LEVELS_HANDLED` opt-in protocol, else filled in by the generic
  `_rollup()` (summed additive counters, metric panel recomputed by `_recompute_metric_panel()`, mirrors
  the four `level_*.sql` templates — see the cross-reference comments in those files). **Job-grain-only
  `multi` trap**: `_recompute_metric_panel()` mirrors the SQL rule exactly, and for base multi/ordm that
  rule is label-based (`weight_correct/weight_total`) with NO job fallback — a source that only carries
  job counters (`weight_*` NA — `labels_total`/`labels_correct` may well be populated, as the Churchill
  modules reconstruct them one-label-per-question since 2026-09, but the multi rule divides `weight_*`,
  not `labels_*`) rolls up to `score`/`accuracy` NULL. The opt-in answer is
  `preaggregated_engine.rollup_with_job_fallback()` (generic `_rollup` + fill NULL `score`/`accuracy`
  with `jobs_correct/jobs_total`), called from `generate_report()` under `CASCADE_LEVELS_HANDLED` — two
  Churchill modules (Correctness-Media, Price and Availability) do exactly this for `objective`/`workflow`;
  the third (Structured Description) moved to base `audit` on a single audit-file source (2026-10) and
  dropped the opt-in, its rollups work natively; do NOT "fix" this by patching
  `_recompute_metric_panel`/the SQL templates (shared semantics) or by faking label counters. A level *finer*
  than every declared grain can't be derived and stays absent, logged once. `ql-project` is skipped with
  a warning whenever sibling segments are present (the SQL path's `ql_sync.process_ql_item` owns that
  level's cross-segment recompute). Every produced level — declared or rolled up — is written through
  `ql_sync.write_ql_table` into the real QL ladder (e.g. Teapot: qa-report tab → `ql-contributor`,
  Overview tab → `ql-objective`, `ql-objective`/`ql-workflow` also derivable by rollup); there is no
  legacy CSV path left. Queue items stay pre-marked `ql_sync="aggregate"` (historical marker name, not
  renamed; no eval parquet either way).
- `mod_generic.py` is the flexible workhorse — prefer extending its DSL options over adding a module.

All transformer output is reindexed to the fixed `EVAL_DTYPES` schema (`pipeline_lib/config.py`).
When adding an eval column it must be added there with an explicit dtype, never left to inference
(absent columns otherwise infer float64-all-NaN and break multi-file DuckDB reads).

**Objective/target lookup cache** (`pipeline_lib/lookups/objective_cache.py`): seven Mode-sourced mappings (project→objectives
registry, srt→cta, cta→assignments, queue→objective, objective→market, objective→target,
project→display name/codename). **`objective→market` is keyed by `project_objective_id`, not deduped
by market** (2026-08 fix): two objectives of the same project can legitimately share a market (e.g. a
rubric split leaving an old generic objective and a new granular one both active resolves to the same
language/country) — `lookup_market_objectives()` always resolves market from the specific objective_id
a caller already has, never the other way round, so a duplicate never shadows the other's market. The
one exception is `lookup_objective_for_market()` (aggregated sources with only a market/workflow string
and no rater/queue identity — e.g. Teapot), which has no way to disambiguate a shared market and falls
back to "the most recently modified objective wins". The 7th table (`project_registry`, `sql_file=project_registry.sql`) is
what `ql_sync.write_ql_table` prefers for the QL ladder's `project_name` column (see above); its
`project_name` column alias against Mode's `project_sl` table has not been validated against a live
Mode connection yet — confirm at the first real `--cache-sync` after this change.
**Two-tier storage**: the durable copy is seven CSVs (`objective_cache_<table>.csv`) plus a manifest
(`cache_manifest.json`: `refreshed_at` + per-file rowcount/sha256, written last — today it covers
only the objective-cache CSVs; `queue_lookup_cache.csv` is a single atomically-written file and
needs no set verification) under
`STATE_CACHE_DIR_PATH` on the SharePoint-synced `PIPELINE_ROOT_PATH` — same folder as
`queue_lookup_cache.csv`, which this doesn't touch. The pipeline's runtime can be an ephemeral
container, so the SQLite mirror at `.cache/objective_cache.sqlite` (override `CACHE_DB_PATH`,
deliberately off the synced tree — SQLite over a file-sync is a corruption hazard) is now a
**derived, disposable artifact** rebuilt from the CSVs, not the source of truth. `refresh_cache()`
(`--cache-sync` / `--auto --refresh-cache`) does Mode → CSV (atomic per file, tmp+swap) → manifest →
local rebuild. **`ensure_local_cache()` runs on every plain `--auto` iteration** (no Mode call): it
compares the manifest's `refreshed_at` against the local mirror's — equal is a no-op (so the sqlite's
mtime, and therefore the resolver cache keyed on it, doesn't change for nothing); different triggers a
rebuild, but only after every CSV's sha256+rowcount is verified against the manifest (SharePoint syncs
files one at a time, so a container can otherwise see a mixed old/new set mid-sync) — a mismatch keeps
the previous local mirror (stale, with a warning) instead of rebuilding from a half-synced set; no
manifest at all keeps whatever local mirror exists, or leaves lookups UNMAPPED if there's none either
(unchanged cold-start behaviour). Lookups never hit Mode or the CSVs, only the local SQLite mirror,
and unresolved → first-class `UNMAPPED` bucket. **Cache tables are keyed by `mercury_project_id`**
(the warehouse doesn't know the pipeline's segments); every entry point accepts the pipeline id and
derives the mercury id (`_mercury_of`). 6 of the 7 Mode queries are real and validated (registry from
`dim_project_objective`, srt→cta from `quality_flow.dim_client_tool_account_sl`, assignments from
`quality_flow.best_cp_sl`, quality targets from `dtl_project_objective_target`, plus queue→objective
and objective→market); the 7th (`project_registry.sql`, project→display name/codename) is real SQL but
its `project_name` column alias is unvalidated (see above). Contributor resolution is the **`ObjectiveResolver`
black box** — input `(project, rater_id, queue_name)`, contributor-first waterfall `contributor →
contributor_queue → queue → single_objective → unmapped_*` — fast (per-project dicts loaded once +
memoisation, ~700k res/sec, zero SQL per row) and transparent (each resolution names its rule;
`objective_rule_<rule>` counters land in the ingestion report). Resolver instances are cached per
(project, db-mtime), so a cache refresh invalidates them automatically. **Contributor/queue conflict
(2026-10)**: when none of the rater's CTA assignments is among the objectives of the queue the row
was rated in, the assignment is stale for that work (Stonecoal: CTA still on the Closed Spanish-Colombia
PO, queue serving the live one); the queue's candidates are narrowed to the market(s) of the rater's
assignments (`contributor_market_queue[_status]`), else the contributor branch runs unchanged. It
never fires when the queue confirms an assignment or the row has no queue. Inferring the objective
from Mercury's live CP instead (CTA inheritance in `cta_objective.sql`) was tried and reverted: the
live CP does not say where the rater actually works (Ogden Main/Experimental leak, WE 2026-10-02).
**Segment `objective_scope` (2026-11, FOB-628)**: an optional top-level DSL key
(`{"name_contains": [...], "name_excludes": [...]}`, case-insensitive on `project_objective_name`)
FILTERS every candidate set of the resolver to one segment's objectives — for a workflow sharing a
Mercury project and its CTAs but reported as its own segment (Waxmallow VSR MOS: raters on both
"English-United States" and "…(VSR MOS)", both Hidden — unresolvable from the data). Resolver cache
key includes the scope; all-out-of-scope rater → `unmapped_out_of_scope`; invalid scope, or one
matching no objective, fails the item. Only `apply_objective_mapping` passes it (PREAGGREGATED /
direct resolver callers stay unscoped).
**`po_status` is a tie-break,
never a filter (2026-10)**: the four objective-listing queries carry Mercury's `po_status`, and
`PO_STATUS_RANK` (Open > Paused > Hidden > Draft > Closed, unknown last) narrows an otherwise
ambiguous candidate set as the LAST step of each branch (`contributor_status`,
`contributor_queue_status`, `queue_status`), plus `single_live_objective` (exactly one
Open/Paused/Hidden objective when the registry has several — the whole live class, not the best tier).
The market→objective lookup orders by the same rank before recency (`status_rank`). A hard
Open/Paused filter was rejected with data: on the account "Open" has 16 objectives, "Hidden" is how
many Falcon projects run, and 10 of 28 live projects have only Hidden/Closed objectives. No cache
table drops objectives by status — `objective_target.sql` in particular stays status-agnostic, since a
frozen Closed objective must still find its target. Old CSVs/mirrors without the column keep working
status-blind (`_table_has_column` probe). **The Mode queries live in `pipeline_lib/sql/mode/`** (one `.sql` per
cache table, alias contract documented in its README); a query still containing the `<<FILL IN>>`
marker is skipped with a warning and its table built empty (rows then resolve UNMAPPED) — no code
change is needed when dropping in new SQL. DataFrame helpers
(`contributor_map_df`/`market_map_df`/`target_map_df`) feed the QL runner's DuckDB views;
`lookup_project_name()` is a plain scalar lookup (no DuckDB view) consumed directly by
`ql_sync.write_ql_table`.

**Market resolution (production since 2026-11-16, Mercury cutover)** —
`pipeline_lib/lookups/market_resolution.py` + `pipeline_lib/sql/mode_falcon/` (queries, README,
`falcon_project_map.csv` = pipeline segment id → Falcon staffing group / project-name fallback, one row
per segment — a segment missing from it resolves `unmapped_no_falcon_project`). Decisions: the roster is
the source of truth, the queue and the DSL `market_signal` only disambiguate; resolution is SRT id →
market, never → PO. `FalconMarketResolver` waterfall (rule per row, frozen as `market_rule`, counted as
`market_rule_<rule>` in the ingestion report): contributor (+ `_queue_mismatch`/`_signal_mismatch`
flags) → contributor_signal → contributor_queue(_active) → contributor_active → signal → queue →
single_market → unmapped_*. The roster keeps ONE row per contributor (not per CP), so a raw column can
carry the per-row market through **`market_signal`** (`pipeline_lib/market_signal.py`, modes
`disambiguate`/`source`, docs/dsl-reference.md; the dispatcher copies it into the `market_signal` eval
column before the transformer runs, a module must keep that column). Uolo declares
`{"column": "source.market", "mode": "source"}` until its roster is fixed (then `disambiguate`).
Informational PO: `roster_objective()` (the roster row's `project_objective_id_for_reports`, blank when
the market has several POs — Chive V3/V4). **`max_bill_id` (2026-11-25)**: informational QL column
right after `market` on every pipeline-grain table that has `market` (not workflow/project), injected by
`ql_sync.write_ql_table` → `add_max_bill_column` (both SQL and PREAGGREGATED paths) from the CURRENT
Falcon cache, NOT frozen into the eval: (project, market) → max-bill (`FalconMarketResolver.max_bill_of`).
Almost always 1:1; where a market has two max-bills (Stonecoal v4 3PD: one with queues, one "PG637"
without) the tie-break is active quality target → any target → has queues, else NULL (Stonecoal
HI-IN/NL-NL/ZH-TW). NULL also where Falcon has no max-bill for the market (Uolo AR-EG/EN-PH, Bay) and
for UNMAPPED. `utils/ql_backfill_max_bill.py` added it to the QL files of weeks ≥ 2026-10-02 without
recomputing (zip backup in `C:\quality_backup\`). **Traceability (2026-11-25)**: `*_market-resolution_<ts>.jsonl`
next to each raw file (replaced the Mercury-era `*_po-resolution_*`, all removed — zip in
`C:\quality_backup\`), one entry per (rater, queue, signal) built from the FINAL frozen eval columns
(`resolution_detail_frame`; workflow_map overrides included): market, rule, plain `reason`,
`needs_review` (mismatch/override/unmapped), informational PO, the rater's roster rows (market/status/
project), the queue's markets and max-bills, `schema_version` 2, `detail_source` transform|backfill; the
ingestion report gets a MARKET RESOLUTION summary (raters per market/rule, cases to review). Report only,
never read back. `utils/market_resolution_backfill.py` rebuilt weeks ≥ 2026-10-02 from the frozen eval
(Falcon facts = cache at backfill time). **Targets** (`lookup_market_targets`/`target_map_df`): Falcon
quality targets — **source `raw_prd.srt_ops.publish__target_export` since 2026-11-25** (was
`appenlens_prd.falcon.falcon_targets`; a CDC mirror, so `falcon_targets.sql` keeps the latest version
per `id` and drops deletes; each row carries its own `market`, used as the key, the max-bill's market
only as fallback; max_bill_id still scopes the row to the project) (metric quality, Placeholder dropped, market-level before agent-level, then generic
rows (blank `sub_project`) before sub-project-specific ones — e.g. a max-bill's "Community Notes" row,
not a target of the whole market; **as of the
reporting week** (2026-11-17): the row whose `[target_week_starting_date, target_week_ending_date]`
interval covers the week (blank bound = open; latest start wins on overlap, then active, then newest),
else the row whose interval is nearest to the week — the table lags and has gaps, a close target beats
none; every caller passes the week as `as_of`, `None` = today; values > 1 are percentages) →
DSL `objective_targets` (explicit market, then `"*"`) → `mercury_market_targets_frozen.csv` (built once
by `build_mercury_target_backup()` from the `utils/mercury_backup.py` snapshot). **Cache**: durable
`falcon_<table>.csv` + `falcon_cache_manifest.json` (+ the frozen Mercury targets) under
`STATE_CACHE_DIR_PATH`, local verified copy in `.cache/falcon` (override `FALCON_CACHE_DIR`); Mode slots
0–3. Staging tools kept: `falcon_staging.py` (reuses the production resolver on its own
`.cache/falcon_staging` tables) + `utils/falcon_staging_compare.py`; `utils/cutover_regression.py`
re-runs transform+QL for recent weeks into an isolated root and compares with production. **Falcon
market backfill (2026-11-17, weeks ≥ 2026-10-09)**: regenerated there (`--include-deprecated` also
reprocesses segments Deprecated since), then `utils/market_backfill_promote.py` `backup` (verified sha256
manifest, `C:\quality_backup\`) → `promote` (dry run, `--apply`) → `restore` if needed. DSL keys are
edited with `utils/masterfile_set_dsl_key.py` (Excel COM, backup first); the Mercury tables were
snapshotted with `utils/mercury_backup.py` into `Pipeline_State/backup/mercury_<ts>/`. `objective_scope`
is obsolete (ignored with a warning: Falcon identifies segments by staffing group).

**Open task — project ids for NEW projects (decided 2026-11-16)**: the segment id invariant
`<18-char alphanumeric id>-<segment>` was always a Mercury/Salesforce project id; existing projects keep
it as a plain identifier (nothing queries Mercury with it). New projects onboarded after the cutover
have none: until the new platform **Origin** provides ids, give them a **synthetic id in the same format**
— `SYN` + 15 alphanumeric characters, incrementing (e.g. `SYN000000000000001-0`); the `SYN` prefix
cannot collide with Salesforce ids (object prefixes `a01`/`a0A`), and no code/validation change is
needed. A new project also needs its `falcon_project_map.csv` row (staffing group / name) and
`_project_name` in the masterfile (the Mercury project_registry cache is frozen). When Origin ids exist,
decide between migrating SYN ids (folder/file/owner renames) or keeping them with an Origin mapping
column.

**DSL `objective_targets` (2026-11, FOB-668; market-keyed since the cutover)**: optional top-level DSL
key `{"<MARKET>": target, "*": target}` (0–100 or 0–1): the target of a market Falcon has no quality
target for (explicit market first, then `"*"`), before the frozen Mercury backup. QL-time, not frozen;
`ql-project` uses the union of the same-base segments' values. Invalid value → ValueError (item fails).
Full contract: docs/dsl-reference.md "objective_targets".

**Mode Analytics client** (`pipeline_lib/lookups/mode_client.py`): THE single Mode implementation — `queue_lookup.py`,
`project_lookup.py` and `objective_cache.py` (all three in `pipeline_lib/lookups/`) are thin users (SQL + caching only, zero REST plumbing).
One report token and one set of credentials for the whole pipeline, from `.env`:
`MODE_REPORT_TOKEN`, `MODE_USERNAME`, `MODE_PASSWORD` (the report needs ≥7 query slots — the objective
cache uses indexes 0–6; the two lookups use slot 0). All disk-backed lookups are in-memory black boxes:
queue maps and objective resolvers load once per file version (mtime-keyed) and serve pure-hash lookups
(~1M+/sec), transparently invalidated when the underlying cache file is rewritten.

**Roots and folder layout**: `PIPELINE_ROOT_PATH` = `c:\quality_pipeline` (a junction into the
SharePoint "Quality Pipeline" library) containing only `project_master_list.xlsx`, `Data_Tables/`
and `Pipeline_State/{queues,cache,logs}`. `RAWDATA_ROOT_PATH` = `c:\quality_raw_data` (rebuilt tree
with the new folder naming; the snapshot stage scaffolds project/week folders from `raw_folder_name`).
A missing snapshot file at the active path restarts the snapshot lineage at id 1 and re-enqueues
everything the raw tree contains.

**Fully deprecated and removed (2026-08)**: the old frozen `c:\dashboard` tree (`OLAP_Export/` +
`Data_Process/` + `Data_Transformed/` + `UniversalQualityV2/`, old masterfile name) and the
`USE_PIPELINE_STATE` toggle that switched between it and the current layout — the pipeline now only
ever knows the current `Pipeline_State`/`Data_Tables` layout. `utils/TOFIX_map_workflow_label.py` and
`pipeline_lib/sql/TOFIX_query_map_info.py` (the ad-hoc `workflow_map` maintenance scripts that read
the frozen `Data_Transformed` parquet) were retired along with it, since they had no other reason to
exist.

## Non-obvious invariants and gotchas

**`START_DATE_DEFAULT` gates all processing**: `config.py` hardcodes `"2026-05-01"` as the earliest
allowed date, regardless of a project's `project_start_date`.

**Market freezing is transform-time**: `market` (and the informational PO) are written once into the
eval rows; parquet written before 2026-11-16 carries the Mercury-resolved values. Re-reading the past requires an explicit backfill (re-transform). At QL time the frozen
column wins; the cache is only a fallback for pre-freezing parquet (read as NULL via the runner's
schema-normalising input view — `union_by_name` alone does NOT add columns no file has). A frozen
`UNMAPPED` stays UNMAPPED.

**`dataset_type: "ANY"` skips header validation**: reserved sentinel for PREAGGREGATED projects; a wrong
file matching `files_filter` sails through to the transformer.

**Excel sheet selection in `load_df_from_filepath()`**: tries a sheet named `spotcheck_data` (historic
name, kept for compatibility), silently falling back to `sheet[0]`. Passing `sheet_name`
(`module_config.sheet_name` for PREAGGREGATED) makes the named sheet mandatory.

**Atomic parquet writes**: `.tmp` + `os.replace()` everywhere (eval and QL) so DuckDB multi-file reads
never see a partially-written file.

**Excel COM required for masterfile updates**: `pipeline_lib/lookups/project_lookup.py --project-sync` uses openpyxl
(read-only) then win32com (save) — openpyxl corrupts Excel's external data connections on save.
Requires pywin32 + Excel on the machine.

**`TransformationQueueManager.pop()` has no "processing" marker**: two concurrent `--transform` runs
can process the same file twice. Don't run concurrent transforms against the same queue.

**`FileLock` doesn't clean up on crash**: next run busy-waits the full 30s timeout; delete the stale
`.lock` manually.

**Unhandled exceptions never block the queue or hide in stderr (2026-09)**: `transform_enqueued_items()`
and `ql_sync()` isolate every queue item — an exception escaping `process_item()`/`process_ql_item()`
(or the queue-file write in `complete_transform`/`mark_ql_sync`) is logged with `logger.exception`
(item id, project, week, filename) and the item is marked `failed` with
`transform_error = unhandled_exception` (+ `exception_type`/`exception_message` in `transform_info`),
while the loop continues; recover by re-enqueueing the item / `reset_ql_sync(item_ids=...)`. `main()`
logs a run banner at every start (host, OS user, Python, git commit + `clean`/`dirty` tree, CLI flags —
check it first when a runner looks stale), logs `Pipeline run crashed in stage '<stage>'` with the full
traceback before re-raising (exit code stays non-zero for the scheduler), and installs `sys.excepthook`
so even errors outside `main()` land in `Pipeline_State/logs/pipeline.log`. Console `print`s are
invisible on the scheduled runner: anything an operator must see goes through `logger`.

**PREAGGREGATED items run once per project-week per run (2026-11)**: every raw file is its own
queue item, but a PREAGGREGATED item ignores its triggering file and re-globs the whole week folder
(with `file_select: "latest"` the trigger is usually not even read — e.g. Churchill Structured's 7
daily `rater_stats_last_7_days_*` files). `transform_enqueued_items()` keeps a run-local
`preaggregated_done` dict: the first successful item of a (project, week) does the work, later ones
are marked `transformed` with `transform_info.deduplicated_by_item` and a short "NOT RE-PROCESSED"
report; a failed item is not recorded, so the next one of the week retries. Nothing is persisted. The
report's `PREAGGREGATED SOURCE FILES` section lists, per grain, the files actually read
(`preaggregated_grains[<level>].files_read`).

**Weekly rater exclusion file (FOB-551, `pipeline_lib/rater_exclusion.py`)**: an optional
`_exclusion.csv`/`.xlsx` (`^_?exclusion[^.]*\.(csv|xlsx)$`, any project) in a raw week folder lists
rater IDs (SRT numeric or UUID) to drop from that week. Never raw data (skipped before `files_filter`
and in PREAGGREGATED globs); fingerprinted into each raw file's snapshot `exclusion_hash`, so editing it
re-enqueues the whole week. Applied in `process_file()` right after the dispatcher on `rater_id`
(counter `skipped_excluded_rater`), and in `preaggregated_engine` on declared levels with `rater_id`
before `build_ladder()`. With a role column only the **Training** rows' IDs are extracted — other
rows are discarded, never an allow-list. A broken file (invalid ID on a Training row, ambiguous ID
column, unreadable) fails the item: a silently ignored exclusion would put trainees back in. Full
contract: docs/pipeline.md "Rater exclusion file".

**Minimum instances per job (`min_instances_per_job`, top-level DSL key, 2026-10)**: optional integer
≥ 1; when ≥ 2, `process_file()` drops every job with fewer than N distinct `rater_id`s from the
transformer output (multireview sources that receive stray instances of old jobs past their WE — a
lone instance already scores zero via the consensus rule, this cleans the volume counters too).
Applied after the rater exclusion (a job demoted below N by an excluded trainee drops as well), never
on PREAGGREGATED. Counters: `skipped_below_min_instances` (funnel) + `jobs_below_min_instances`.
Invalid value / missing `job_id`-`rater_id` columns / all jobs below threshold fail the item loudly
(`invalid_min_instances_per_job` / `min_instances_columns_missing` / `all_jobs_below_min_instances`).
Full contract: docs/dsl-reference.md "min_instances_per_job".

**UQD keeps the most recent submission per (rater, job) (2026-11-17)**: `mod_uqd` stable-sorts by the
export's `review_ts (<timezone>)` column before `drop_duplicates(keep="last")` — file order alone kept an
older resubmission in half the cases. Counter `skipped_duplicate_submission`, `dedup_order` in the stats
(file order when the export has no `review_ts` column). Applied forward only: weeks transformed before
were NOT re-transformed (decision 2026-11-17).

**`id_format_check()` rejects Excel-auto-formatted IDs**: any job/rater/auditor ID containing `e`/`E`
(scientific notation) is discarded. Check raw exports if rows silently drop. All transformer modules
run it through the shared `transformer_utils.apply_id_checks()`, which splits the drop into two
counters: **`skipped_not_audited`** (the auditor column is *blank* in the raw file — an unaudited job,
expected attrition of 90%+ on an "all jobs" export) and **`skipped_invalid_id`** (an ID is present
but malformed — the real Excel case). A file whose rows are 100% unaudited fails with
`transform_error = no_audited_rows` (not the generic `empty_output_file`), and the report says the
export carries no audits rather than blaming the IDs. UQD's `ignore_missing_auditor_id` keeps its
legacy semantics through the helper's `auditor_placeholder` (blank *and* malformed auditors both
take the placeholder, nothing is dropped for them).

**`pipeline_utils.load_csv_file()` is two-pass**: strict C-engine (UTF-8, then Latin-1) with a
permissive Python-engine fallback (`escapechar='\\'`) that can silently mis-read quoted-comma headers.

**`mod_generic.py` boolean coercion is implicit**: `0 → False`, non-zero → True; `"agree"/"correct"` →
True, `"disagree"/"incorrect"` → False; unexpected values become `pd.NA` (counted missing, not errored).

**Ingestion-report drop counters are matched by name prefix**: `transform_rawdata.generate_report()`
folds any transformer counter named `skipped_*`/`discarded_*`/`rows_skipped_*` into the input→output
funnel; rows dropped without a matching counter are flagged "unaccounted (silent filters)". When adding
a row filter to a transformer, emit a prefixed counter or the drop is invisible. Reports are written
NEXT TO the raw files under `RAWDATA_ROOT_PATH` (`<rawfile>_report_<ts>.txt`). When the transformer
returns an empty frame, `process_file` promotes the module's own `etl.transform_error` (e.g.
`no_audited_rows`, `df_empty_after_filtering`) to the queue row's top-level `transform_error`;
`empty_output_file` is only the fallback when the module gave no reason.

**QL score semantics**: `score_label` = `weight_correct/weight_total` (weighted), `score_job` =
`jobs_correct/jobs_total` (scorable jobs only) — these two are internal/informative and are only
**output** as columns at levels 1–2 (`ql-label`, `ql-job`), where the label/job distinction is the
point. At levels 3–6 (`ql-contributor`, `ql-objective`, `ql-workflow`, `ql-project`) they are
computed internally (still feeding `score`/`accuracy`) but dropped from the final SELECT in favour of
a **named metric panel**, in this fixed order: `score`, `accuracy`, `precision`, `recall`, `f1`,
`exact_agreement`, `relative_agreement`. `exact_agreement` = `labels_exact/labels_total`,
`relative_agreement` = `labels_relative/labels_total` (renamed from `score_exact`/`score_relative` at
every level, 1–6, for consistent naming; both NULL when their denominator is 0 — the
`labels_exact`/`labels_relative` counters are only populated for base ordm, so these are 0.0, not
NULL, for halo/audit/multi rows that have labels). `accuracy` is the old base-dependent job/label rule
— `COALESCE(score_job, score_label)` for halo/audit, `score_label` for multi/ordm — now surfaced under
its own name instead of only living inside `score`'s ELSE branch.
`score` is the **primary metric**, selected per row by the masterfile's `_project_metric`
(frozen into eval as `pipeline_metric`, case-insensitive, at every level 1–6): `'f1'`/`'precision'`/
`'recall'` pick the matching column; `'exact agreement'` (or `'exact'`) picks `exact_agreement`;
`'relative agreement'` (or `'relative'`) picks `relative_agreement`; `'accuracy'`, `'agreement'`, blank,
and any unrecognised value all fall back to the `accuracy` rule described above (see the "SQL
templates" Score rule above — its ELSE branch is exactly `accuracy`). `pipeline_utils.
get_project_metadata()` warns (but does not alter the frozen passthrough value) when
`_project_metric` is a non-blank value outside the known domain
`{accuracy, agreement, f1, precision, recall, exact agreement, relative agreement, exact, relative}` —
this domain now includes the bare `'exact'`/`'relative'` convenience aliases the SQL `score` CASE
accepts, so they no longer warn spuriously. `is_above_target` (level_contributor), and `rater_score`/
`raters_above_target`/`pct_raters_above_target` (level_objective's internal per-rater rollup)
follow the same primary-metric selection as `score` — they are NOT still hardcoded to
accuracy/agreement. **The target panel extends to levels 5–6** (2026-08): `ql-workflow` and
`ql-project` carry `project_objective_target` = MAX of the per-objective resolved targets in scope
(target is per-objective; objective is not a key at these grains), plus `raters_above_target`/
`raters_evaluated` = SUM of the per-objective counts and `pct_raters_above_target` = above/evaluated —
all four sit between `relative_agreement` and `pipeline_base`. The SUM deliberately deviates from the
non-additivity note in docs/project-objective-plan.md (a rater spanning objectives is counted once per
objective at BOTH numerator and denominator — absolute counts can overstate headcount, pct stays in
[0,1]; same accepted trade-off as `SUMMABLE_DISTINCT_COUNTERS`). An objective with no resolved target
contributes raters to the denominator but NULL to the numerator (SUM skips it). The PREAGGREGATED
mirror: `ROLLUP_MAX_COLUMNS` + the workflow/project raters branch in `_rollup()`, plus a
`build_ladder()` backfill that copies the 4 columns from the cascaded workflow row onto a *declared*
project row that couldn't compute them (Churchill's weekly overall-stats source; single-segment
equivalence guaranteed by the ql-project sibling guard). The PREAGGREGATED Teapot module (`mod_a01TR00000hKP4qYAG-1_Teapot.py`) hand-builds
`ql-contributor`/`ql-objective` rows and must match this panel column-for-column (its `score`==
`accuracy` always, since its only source data is job-grain pass/fail and its masterfile
`_project_metric` is `Accuracy`; `precision`/`recall`/`f1`/`exact_agreement`/`relative_agreement` are
NA — not computable from that source). A multi/ordm label with no consensus stays in `ql-label` with
`labels_total = 0`; a job with no determined labels has `jobs_total = 0` but still counts in
`jobs_distinct`.

## Legacy support removed (2026-08)

The temporary `smr-*`/`uqv2-quality-rater` CSV bridge for the OLD, frozen Power BI dashboard
(`pipeline_lib/legacy_support.py`, `pipeline_lib/legacy_support_preagg.py`,
`pipeline_lib/sql/legacy/*.sql`, plus the hooks in `transform_rawdata.py` and
`preaggregated_engine.py`, and the `.env` vars `LEGACY_EXPORT_ROOT_PATH`/`LEGACY_RAWDATA_ROOT_PATH`)
has been deleted along with the old dashboard it fed. Nothing in the current pipeline reads the
masterfile's `_legacy_id`/`_legacy_raw_path` columns anymore — they can be dropped from
`project_master_list.xlsx` whenever convenient.
