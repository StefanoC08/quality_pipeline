# Project Objective — new reporting hierarchy (design)

> Branch `refactor_project_objective`. See also `docs/refactor-plan.md` §4 (UQA), of which this
> work is the concrete first step.

---

## UPDATE 2026-08-05 — 6-level ladder, implemented (read before the rest)

The design below was **implemented with amendments** decided by the user. Where this box
contradicts the following sections, the box wins.

1. **Six levels, not five** (§1 superseded). The implemented ladder (`pipeline_lib/sql/levels/`):
   label → job → contributor → **project_objective (= market, a single level: the 1:1 mapping of
   cache B makes `market` a denormalized attribute of the objective row)** → **workflow
   (= segment: the masterfile has one row per project-segment; key = `pipeline_project_id` with the
   `n<digit>` suffix)** → **project (key = id stripped of the suffix via `r'n[0-9]$'`,
   equivalent to `mercury_project_id`; aggregates ACROSS masterfile rows — the runner unions the
   parquet files of the sibling segments of the same base)**.
2. **`workflow` changes meaning** (§10 #6 closed): in the QL ladder "workflow" is the segment. The
   UQv2 column `workflow` (queue, or market for workflow_map projects) is called
   **`audit_queue_name`** in the new tables: an attribute at levels 1–2, never in the key, and
   `audit_queues_distinct` at levels 3–6.
3. **No dual track** (the "additive/byte-identical" premise is superseded): the legacy layer (~30
   templates, olap_sync, queryrun, legacy parquet, CQR, SPOTCHECK) has been **removed from the repo**;
   the current dashboard is frozen on the CSVs already written and the new one is built on the QL tables.
4. **Output** (§6 superseded): new area `Data_Tables/{parquet,csv}/<owner>/<week>/
   <owner>_<week>_ql-<level>.{parquet,csv}` — dual format, no base in the filename (the
   projections are shared across bases). `--ql` stage, trailing column `ql_sync`
   (true/failed/no_parquet/aggregate/skipped_backfill), reset with `reset_ql_sync`.
5. **No backfill** (§10 #8 decided): the QL tables start from the weeks transformed after the
   deploy (`utils/ql_mark_backfill_skipped.py` marks the history); targeted recovery via
   `reset_ql_sync(item_ids=...)`.
6. **Progress status**: §9 steps 1–4 done (cache+stage, columns frozen at transform time
   with A-vs-B check, post-consensus fact for the 4 bases, 6 projections, `--ql` stage wired into
   `--auto`). Still missing: the text of the 3 Mode queries (while they are `<<FILL IN>>`, everything resolves UNMAPPED) and the
   pre-aggregated path (§5, AGGREGATE still on the old flow).
7. **Rename (2026-08-05)**: the canonical schema "UQv2 / Universal Quality V2" is now called
   **eval** — it is level 0 of the ladder (the highest-granularity table, one row per evaluation),
   parquet only (no CSV, to save space), `*_ql-eval.parquet` files in the same `Data_Tables\parquet`
   branch as the other tables. In the code: `EVAL_DTYPES`, `convert_to_eval`,
   `EVAL_PARQUET_DIR_PATH`. Where this document says "UQv2" read "eval".
8. **Cascading contributor→objective resolution (2026-08-05)**: the monolithic cache A is
   replaced by 4 tables (registry project→objectives, srt→cta, cta→assignments,
   rating_queue→objective; queries in `pipeline_lib/sql/mode/`, slots 0-3) and by the black box
   `ObjectiveResolver`: input `(project, rater, queue_name)`, cascade queue →
   single-objective project → contributor's unique assignment → UNMAPPED (with an
   explanatory rule: ambiguous / unknown_rater / no_data / no_cache). §4.1 (A-vs-B check) and the
   freezing semantics remain unchanged; freezing now uses the row's queue_name.
9. **New registry (2026-08-05)**: `project_master_list.xlsx` models segments explicitly
   (`_mercury_project_id`, `_pipeline_segment`, `_pipeline_full_segment_id` = `<mercury>-<seg>`);
   `_project_target` no longer exists (cache C is the source of targets). The project level is
   keyed on `mercury_project_id`, no more `n[0-9]$` regex.
10. **Pre-aggregated path implemented (2026-08-06)** — corrects point 6: it is no longer missing. DSL
    `module: "PREAGGREGATED"` (legacy value `"AGGREGATE"` canonicalized for backward compatibility),
    `module_config.source_grains` (fallback `aggregation_levels`, same shape). Engine
    `pipeline_lib/preaggregated_engine.py` (formerly `aggregate_engine.py`): the level declared by the
    module's `generate_report()` always wins; undeclared coarser levels are
    derived in cascade (`build_ladder()`/`_rollup()`, with the `CASCADE_LEVELS_HANDLED` opt-in to have
    the module itself compute them), those finer than every declared level stay absent
    (not recoverable from a rollup). Every produced level — declared or derived — goes through
    `ql_sync.write_ql_table` into the actual QL ladder; the old legacy CSV path `agg-<level>`
    and the historical keys `smr-*`/`dmp-*`/`uqv2-*` have been removed (key not in `QL_LEVELS` ⇒
    `ValueError`). New `data_origin` column (`eval`/`preaggregated`/`preaggregated_rollup`), trailing,
    on levels 1-6. Migrated examples: `mod_a01Hs00001q1a2WIAQ-0_ChurchillStructured.py`
    (contributor+project), `mod_a01TR00000Eb8KdYAJ-0_Stonecoalv43PD.py` (contributor only); Teapot
    (`mod_a01TR00000hKP4qYAG-1_Teapot.py`) stays on the legacy DSL name `aggregation_levels`/
    `AGGREGATE`, working via the two backward-compatibility fallbacks.
11. **`ql-stream`, seventh parallel level (2026-08)**: PO and rating_queue have no fixed hierarchy
    (N:M verified on real data: training queues shared by all the language-POs of a project,
    each PO fed by several queues) — no scalar column on `ql-objective`, no explode of
    its rows (it would break the "one row = one objective" contract and the additive rollups already in use).
    Solution: `ql-stream` (`pipeline_lib/sql/levels/level_stream.sql`), rollup by
    `(rating_queue_name, project_objective_id)` — PO **stays in the key** here (genuine per-PO
    drill-down within a single queue); `market`/`market_overridden` travel as informational columns
    (PO→market is a clean n:1 function, so they never re-split a group). Parallel to
    `ql-contributor`/`ql-objective`, not a step 7 of the 1-6 ladder (there is no
    contributor→objective→stream cascade: every level stays computed independently from the fact). It lives in
    `cfg.QL_SQL_ONLY_LEVELS`, outside `cfg.QL_LEVELS` (the cascade order that
    `preaggregated_engine.build_ladder()` walks) because the generic rollup cannot derive "stream"
    for any engine — PO↔rating_queue is N:M, not a coarsening — not because a
    PREAGGREGATED project cannot in principle have per-queue data: a PREAGGREGATED module can
    still **declare** `"stream"` directly in its own `source_grains` if its source
    already contains it; `build_ladder()` accepts a declared `QL_SQL_ONLY_LEVELS` level as-is, without
    ever rolling it up automatically. If it is not declared (2026-09), `ql-stream` is still written as
    the "queue-less" cut of `objective` (`rating_queue_name` NULL, one row per PO, measures copied
    as they are — `derive_stream_from_objective()`): it is the same table that `level_stream.sql`
    produces for an eval project whose transformer emits no queue, so every project has
    `ql-stream`. `utils/ql_backfill_stream.py` creates the missing historical files from the already-written `ql-objective`.

12. **Parallel label ladder (2026-09)**: `ql-contributor-label`, `ql-objective-label`,
    `ql-workflow-label`, `ql-project-label` (`cfg.QL_LABEL_LEVELS`) — the twins of levels 3–6 with
    `label` added to the key, created for the Churchill projects (every "question" of the double review is
    a label) that must expose per-label scores per rater/market. `ql-label` (level 1) is the
    common base of the two ladders. Fixed rules: `jobs_total`/`jobs_correct` always NULL (a job spans several
    labels, summing them per label would double count), hence `score` is label-based for every base and
    `accuracy == score_label`; no target panel (the target is per objective, not per label); the two
    ladders do not feed each other. SQL path: `level_<twin>_label.sql`, `ql-project-label`
    from the same cross-segment union as `ql-project` (`cfg.QL_PROJECT_GRAIN_LEVELS`). PREAGGREGATED
    path: `build_ladder()` walks the label chain with the same rules as the standard one
    (label→objective→workflow→project is a real coarsening, unlike stream); a module that
    declares no label grain gets degenerate copies (`label` NULL) of the standard levels
    (`derive_label_level_from_twin()`, `cfg.QL_LABEL_TWIN`), one that declares at least one gets the
    real chain. Historical backfill: `utils/ql_backfill_label_ladder.py`.

    (A sibling table, `ql-queue` — key `(rating_queue_name, market)`, PO deliberately excluded
    and consolidated by market — existed from 2026-08 until its removal, once it was judged that
    `ql-stream` alone covered the queue drill-down need; see the git history of
    `level_queue.sql` if that market-consolidated rollup is ever needed again.)

---

## 1. Objective

Add 5 tables of decreasing granularity, each a logical roll-up of the previous one:

| # | Level | Row key |
|---|---|---|
| 1 | **label** | `pipeline_project_id, reporting_week, workflow, job_id, rater_id, label` |
| 2 | **job** | `pipeline_project_id, reporting_week, workflow, job_id, rater_id` |
| 3 | **contributor** | `pipeline_project_id, reporting_week, workflow, rater_id` |
| 4 | **project_objective** | `pipeline_project_id, reporting_week, project_objective_id` |
| 5 | **project** | `pipeline_project_id, reporting_week` |

The step from 3 to 4 goes through the objective associated with the contributor; for projects that
deliver already-aggregated data, level 4 (or 3) is the **entry** point, not a roll-up.

```
granular:         raw ─► UQv2 (+ frozen project_objective_id) ─► label ─► job ─► contributor ─┐
                                                                                              ├─► objective ─► project
pre-aggregated:   raw ─► mapper ─────────────────────────────► [entry level] ────────────────┘
```

---

## 2. Decisions made

> **Schema freedom (decided)**: the new tables have no compatibility constraints with the
> old ones and **no reconciliation between past and future is required**. Therefore: no
> history reconstructed after the fact, no mandatory backfill, and where the choice is between
> "simple but with mixed history" and "correct but with an SCD2 to maintain", simple is preferred.
> The divergences from the old tables (§8) remain to be documented, not eliminated.

| Topic | Decision |
|---|---|
| Temporal semantics of the mapping | **Frozen at transform time**: `project_objective_id` becomes a UQv2 column, written only once. Stable and reproducible history; revisiting the past requires an explicit backfill. |
| Score at levels ≥ contributor | **Volume-weighted** (`sum(correct)/sum(total)`), computed from the additive counters. No average of averages. |
| "label" level | **Fact table**: one row per judged label. The job level is its exact aggregate. |
| "project" level | **Pipeline Project**, `n<digit>` segment suffixes included — like the current reports. |
| Market ↔ objective mapping | **1:1** (within the project, see §4). It will replace `workflow_map`, which stays alive until the old tables are deprecated. |
| Entry level | A **declared** property in the DSL (`source_grain`), not inferred from the data. |
| Cache source and storage | One **Mode Analytics query** per table, materialized in a **local SQLite** outside the synced tree (§4.2). |
| `raters_above_target` | Computed only where contributor-grain data exists, otherwise **NULL** (§7.2). |
| Reconciliation between levels | Every level is computed from the fact table: the project level is **not** the sum of the objectives' distinct counts (§3.3), and that is fine. |
| Target grain | **Per `project_objective`**, from cache C. A uniform project target remains expressible as the same value on all its objectives. |
| Where the target lives | **Frozen column** in the contributor and objective tables (§7.2). No separate dimension, no versioning: the target is a **calculation input** for `raters_above_target`, not a display threshold. |

---

## 3. Data model

### 3.1 New UQv2 columns

Added to `UQ_V2_DTYPES` (`pipeline_lib/config.py`) with an explicit dtype — the file's invariant
requires every new column to be declared, never left to inference:

| Column | Dtype | Notes |
|---|---|---|
| `project_objective_id` | `string` | frozen at transform time; `UNMAPPED` if the cache does not resolve |
| `project_objective_name` | `string` | denormalized for the dashboard (optional, see §9) |
| `market` | `string` | the resolved market, today overwritten inside `workflow` by the `workflow_map` path |

### 3.2 Fact table grain and consensus

The current UQv2 row is per `(job_id, rater_id, auditor_id, label)`: in multi-review bases the
**same job×rater×label has multiple rows, one per auditor**. Exposing the fact table as it is would
cause **double counting** at the job level.

**Design decision**: level 1 is **post-consensus** — one row per `(job, rater, label)`,
with `auditor_count` as a counter and the consensus logic (`label_occurrences → majority →
consensus → final_decision`, today duplicated in the multi/ordm templates) applied **only once**
in the derivation, not in every report. It is the same factorization foreseen by `refactor-plan.md` §4.

### 3.3 Counters and metrics

All levels carry the **same set of additive counters**; the derived metrics are
**recomputed at each level from the counters**, never averaged:

- `labels_total`, `labels_correct`
- `tp`, `fp`, `tn`, `fn`
- `jobs_total`, `jobs_correct` (from `job_override_score` for halo/audit)
- `weight_total`, `weight_correct`
- `labels_exact`, `labels_relative` (`ordm` base only, otherwise 0)

Derived: `score = labels_correct / labels_total` (or `jobs_correct / jobs_total` depending on
`pipeline_metric`), `precision = tp/(tp+fp)`, `recall = tp/(tp+fn)`, `f1`.

**Distinct counts are not additive** (`contributors_active`, `jobs_distinct`,
`auditors_distinct`): summing the contributors of two workflows overestimates those working on both.
Therefore **all 5 levels are computed from the fact table**, not each from the previous one: the
roll-up is logical, the materialization is independent per level. Negligible cost (DuckDB on
a single parquet-week), and every level is reproducible in isolation.

---

## 4. The caches

Three distinct tables, refreshed on every pipeline run:

**Cache A — contributor → objective**

```
contributor_id (srt_id)   TEXT
pipeline_project_id       TEXT      -- ASSUMPTION, see §9
project_objective_id      TEXT
project_objective_name    TEXT
updated_at                TIMESTAMP
```

**Cache B — market ↔ objective** (1:1 within the project)

```
pipeline_project_id       TEXT      -- ASSUMPTION, see §9
market                    TEXT
project_objective_id      TEXT
project_objective_name    TEXT
updated_at                TIMESTAMP
```

**Cache C — target goal** (see §7)

```
pipeline_project_id       TEXT
project_objective_id      TEXT
target                    DOUBLE    -- normalized 0-1, like _project_target today
updated_at                TIMESTAMP
```

### 4.1 Cross-consistency

Since B is 1:1 and A points to the same objectives, the two sources can contradict each other (a
contributor assigned to an objective different from that of the market of their rows). A
runtime check compares the two resolutions where both are available and **logs the conflicts with
counts**, without blocking the run — this is the kind of error that would otherwise be discovered as
wrong numbers in the dashboard weeks later.

### 4.2 Storage, TTL, failure mode

**Source: one Mode Analytics query per table**, with the same REST transport already used by
`queue_lookup.py` (patch the query in the report → trigger run → download CSV).

**Storage: a small SQLite database** (one table per cache + a `cache_meta` table with
`last_refresh` per table, which is where the TTL lives).

> **File location: outside the synced tree.** `PIPELINE_ROOT_PATH` is a synced folder
> (SharePoint) and SQLite on top of a file sync is a recipe for corruption and phantom locks:
> the sync does not understand the journal/WAL and may copy the `.db` mid-transaction. Since it is
> a cache regenerable on every run — no data to preserve or share — it goes on local disk,
> with a configurable path (`CACHE_DB_PATH`, default under `%LOCALAPPDATA%`). If the
> cache is lost, the next run rebuilds it.

**Result set contract** (defined here, the Mode query adapts to these aliases — so the query
can change without touching the code):

```
cache A:  contributor_id, pipeline_project_id, project_objective_id, project_objective_name
cache B:  pipeline_project_id, market, project_objective_id, project_objective_name
cache C:  pipeline_project_id, project_objective_id, target
```

- **TTL**: unconditional refresh at the start of the run (`--objective-sync`), plus a numeric
  safety TTL for stages launched individually (proposed default: 24h).
- **Failed refresh**: proceed with the **stale** cache and an explicit `WARNING` in the log and in the
  ingestion report. Reason: blocking the run would stop the whole dashboard over a problem with an
  ancillary mapping. If the cache is **absent** (first run, failed refresh), the rows
  get `UNMAPPED` and levels 4-5 are written with that bucket.
- `UNMAPPED` is a first-class value, **not a discard**: the project level remains the exact sum
  of the objectives and the coverage gap is measurable in the dashboard.

### 4.3 Point of application

Since the mapping is frozen, the cache is consulted **at transform time**:

```
snapshot ─► enqueue ─► [objective-sync] ─► transform ─► olap ─► pbi
```

New stage in `main.py`, also run in `--auto` before `transform`, launchable on its own
with `--objective-sync`. For `AGGREGATE`/pre-aggregated projects the resolution happens in their transformation
path (which does not write parquet), with the same rules.

---

## 5. Pre-aggregated path

New DSL key `source_grain ∈ {label, job, contributor, objective}` to declare the entry
level. Rules:

- `objective` entry: no cache A; the objective is resolved from the market via cache B (or is already
  in the data, see §9). Levels 1-3 do not exist for that project → reports **skipped with a
  clear log**, as is already the case today for AGGREGATE projects;
- `contributor` entry: cache A as for the granular ones, levels 1-2 skipped;
- aggregated projects **with no market at all in the data** (the three `mod_a01Hs00001q1a2*`, which explicitly declare
  "the whole project is one bucket"): objective declared statically — see §9.

The modules in `aggregate_transformers/` today rebuild by hand the column schema of the
final reports. With this design they emit the canonical counters and the 5 levels are born from the **shared
templates**, eliminating the silent divergence at every template change (§4 of refactor-plan,
section S16).

---

## 6. Output

Layout identical to today — and with `project` = Pipeline Project **all the levels fit inside**:

```
OLAP_Export/Export/<pipeline_project_id>/<week>/
    <pipeline_project_id>_<week>_<base>_ql-label.csv
    <pipeline_project_id>_<week>_<base>_ql-job.csv
    <pipeline_project_id>_<week>_<base>_ql-contributor.csv
    <pipeline_project_id>_<week>_<base>_ql-objective.csv
    <pipeline_project_id>_<week>_<base>_ql-project.csv
```

Power BI/CQR consumption unchanged for the old tables; the new ones are added to the dataset.

SQL implementation: **one derivation per base** (`halo`/`multi`/`audit`/`ordm`) that produces the
post-consensus fact, plus **5 projections shared** across all bases — 9 files instead of the 20 that
replicating the current pattern would require (5 reports × 4 bases). `queryrun.py` stayed as it was
for the old templates (later removed together with the legacy layer); for the new ones a rendering that
**raises** on unknown placeholders must be used (`SafeDict` let unknown ones through as text
and the failure became silent malformed SQL — behaviour also removed with the legacy
layer; the current renderer is `pipeline_lib/sql/levels/runner.py`, strict).

---

## 7. Target and masterfile

### 7.1 The target is already inconsistent today

It lives in two places with two different semantics:

1. `_project_target` from the masterfile → normalized 0-1 by `pipeline_utils.get_project_target` →
   **frozen** in the UQv2 column `pipeline_project_target` at transform time;
2. the **same** value re-read **at report time** (`olap_sync.py:69`, removed with the legacy report
   layer) and injected into the templates as the scalar placeholder `{target}` (`queryrun.py:65`, likewise).

A change to the target therefore updates the regenerated reports but not the parquet files already written: the two
sources silently diverge. To be solved now, not later.

### 7.2 The target is a calculation input, and must be frozen in the row

**Decided**: the target is the threshold used to produce the **raters above target** at the
objective level. It is not a display attribute but a **calculation input that collapses the
granularity**: the count can only be produced where the contributor rows still exist, and
once produced, the target used must be in the row — otherwise the number and the displayed threshold
can diverge. Hence: **frozen column, no versioning, no `dim_target`.**

Added columns:

| Level | Column | Notes |
|---|---|---|
| contributor | `project_objective_target` | the target applied to that row |
| contributor | `is_above_target` | `boolean`; makes the upper-level count **auditable** row by row |
| objective | `project_objective_target` | the target used for the count |
| objective | `raters_above_target` | distinct count of contributors above the threshold |
| objective | `raters_evaluated` | denominator: **all** contributors with data in the objective/week, no minimum volume threshold (decided: keep it simple) |
| objective | `pct_raters_above_target` | derived, `raters_above_target / raters_evaluated` |

**Availability rule (decided)**: `raters_above_target` (and the related columns) are computed
**only if contributor-grain data exists**. For projects that already enter at objective grain
(§5) the three columns are **NULL** — not zero, which would be indistinguishable from "no rater above
the threshold". `project_objective_target` is still populated from cache C.

Freezing point: the target is resolved from cache C **when the objective row is
written** (report time) and is never rewritten. If a `(project, week)` partition is
regenerated after a target revision, that week adopts the new value — accepted:
there is no historical reconciliation requirement (§2), and the target is always readable in the row
next to the number it produced.

Mind a property of `raters_above_target`: it is **not additive**. The roll-up to the project level
cannot sum the objectives' counts if a contributor appears on several objectives —
one more reason to compute every level from the fact table (§3.3) and not from the previous level.

### 7.3 Masterfile changes

| Column | Change |
|---|---|
| `Target Goal` / `_project_target` | From source to **optional override**: cache C wins when it resolves, the masterfile remains a fallback (projects not yet registered at the source). **Not removed**: `get_project_target`, `pipeline_project_target` and `{target}` feed the old templates, which must remain unchanged. |
| `_source_grain` (new) | Declared entry level: `label` \| `job` \| `contributor` \| `objective` (§5). Default `label` = current behaviour. |
| `_project_objective_id` (new) | Static objective for pre-aggregated projects that carry no market (§10 #5). Empty for all the others. |
| `_project_config` → `workflow_map` | Stays active until the old tables are deprecated (§8 #2). |

The **live** masterfile (`PIPELINE_ROOT_PATH/OLAP_Export/project_masterfile.xlsx`) is not touched
without explicit approval: the new columns are handled on the code side with backward-compatible defaults
(absent column = current behaviour), so the file can be updated whenever you like without
synchronizing the two things.

---

## 8. Expected divergences from the current tables

To be put in writing now, because they will stand out in the dashboard:

1. **Higher volumes** for projects with `workflow_map`: today `dispatcher.py:96-117` **discards** the
   `UNMAPPED` rows; the new tables keep them in the `UNMAPPED` bucket.
2. **`workflow` changes meaning**: today for those projects it contains the market; in the new
   tables the market lives in `market`/`project_objective_id` and `workflow` goes back to its own
   meaning. The old tables keep seeing the current behaviour until deprecation.
3. **Empty history at the start**: the parquet files already written have no `project_objective_id` (read as
   NULL thanks to `union_by_name=true`). A decision on the backfill is needed (§9).

---

## 9. Proposed implementation order

1. ~~**Cache infrastructure**: SQLite + Mode provider + `--objective-sync` stage.~~ **DONE**:
   `pipeline_lib/mode_client.py` (reusable Mode client), `pipeline_lib/objective_cache.py`
   (SQLite, all-or-nothing refresh, lookup), `CACHE_DB_PATH` in `config.py`, `--objective-sync`
   in `main.py` (also in `--auto`, before the transform). No consumer, no schema
   change, zero impact on the output. **Only the text of the three Mode queries is missing**: while
   they contain the `<<FILL IN>>` marker the stage is skipped with a warning, without calling Mode.
2. **New columns** in `UQ_V2_DTYPES` + objective resolution at transform time for the granular
   projects (`workflow_map` stays active in parallel, old tables unchanged).
   Mandatory check: regenerate the reports of a `(project, week)` before and after and
   **diff the headers** of the CSVs — some templates end with `SELECT *` from a CTE, and if one
   of those CTEs propagated the raw columns, the new columns would end up in the existing CSVs.
   Static check done on `smr_error_contribution_halo` and `smr_rater_label_halo`: the final CTEs
   are explicitly projected, so the risk seems theoretical — but it must be verified on all of them.
3. Post-consensus fact derivation for one base (`audit`) + levels 1-3, comparison of the headline
   numbers with the current CSVs of the same week.
4. Levels 4-5 and the other three bases.
5. Pre-aggregated path (`source_grain`) and `AGGREGATE` projects.
6. Cache C + `raters_above_target` at the contributor/objective levels (§7).
7. Backfill of the history, if decided.

Every step leaves the pipeline working and the current tables unchanged.

---

## 10. Open (assumptions in use, to be confirmed)

| # | Question | Current assumption |
|---|---|---|
| ~~1~~ | ~~Source of the three mappings~~ | **Decided**: one Mode Analytics query per table, storage on local SQLite (§4.2). The **text of the three queries** remains to be provided: the alias contract is in §4.2, so the code is written first and the query slots in afterwards |
| 2 | **Key of cache A**: `contributor_id` alone or `(contributor_id, pipeline_project_id)` | Composite key: the objective is project-scoped and a contributor can work on multiple projects |
| 3 | **Key of cache B**: is `market` globally unique or within the project | Composite key `(pipeline_project_id, market)` — a market such as `en-US` exists in many projects |
| 4 | Projects already at objective level: do they carry an **objective id** in the data or only the market | Only the market → cache B is the single entry point for the pre-aggregated ones |
| 5 | Aggregated projects **without a market** (`mod_a01Hs00001q1a2*`) | Objective declared statically in `_project_config` (or in a masterfile column) |
| 6 | Does `workflow` remain a dimension in the new levels? | Yes, with its own meaning (queue/workflow), alongside `project_objective_id` |
| 7 | Definitive list of **metrics per level** | The set in §3.3; to be extended if something required by the dashboard is missing |
| 8 | **Backfill** of the history | None by default (the new tables start from the current week). Alternative: one-shot script over N weeks with the current mapping, declared as an approximation (not point-in-time) |
| 9 | Denormalized `project_objective_name` in the parquet files | Yes, but frozen like the id: a rename of the objective does not propagate to the history |
| ~~10~~ | ~~Target grain~~ | **Decided**: per `project_objective` (§2) |
| 11 | Is there **one target per metric** (score, F1, …) or only one per objective | Only one, as today (single `_project_target` normalized 0-1) |
| ~~12~~ | ~~Eligibility for comparison / minimum volume~~ | **Decided**: no threshold, all contributors in the denominator. Accepted consequence: on low-volume objectives a contributor with few jobs can push `pct_raters_above_target` upward |
| 14 | `is_above_target`: **inclusive** comparison (`score >= target`) or strict (`>`) | Inclusive |
| 15 | Which score is compared with the target | The contributor-level score according to `pipeline_metric` (label-based for multi/ordm, job-based for halo/audit) |
| ~~13~~ | ~~Separate `dim_target` or target denormalized in the facts~~ | **Decided**: separate dimension (§7.2) |
