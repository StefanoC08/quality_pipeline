# Refactor Plan — Quality Pipeline (v3)

> Plan for refactoring towards a containerised architecture (Docker on EC2) with state on Postgres.
> Version 3 (2026-09-14): removes the sections made obsolete by the pragmatic refactor of the QL table
> ladder carried out in the real code (2026-08, see `CLAUDE.md`), independently of this plan.
> **In particular, the following were removed entirely**: the old S2 (CQR/SPOTCHECK deprecation —
> already done in the repo), the whole §4 "UQA" section and sections S14-S16 that implemented it (the
> unified aggregate schema they proposed was never built that way; in its place the code today has
> the **QL table ladder** — 6 levels + `ql-stream` — with a different design: see
> `CLAUDE.md` for the authoritative, up-to-date schema). The surviving sections were corrected where
> they cited files/modules/names that no longer exist (legacy OLAP layer: `olap_sync.py`, `queryrun.py`,
> the `smr_*.sql` templates, `query_map_info.py`, the old `UQv2`/`UQ_V2_DTYPES` schema, the
> `AGGREGATE` module/`aggregate_engine.py`), but they **have not been re-verified line by line**: before
> executing a section, an agent must still read the real code and treat this plan as
> intent/target, not as current truth. See the "⚠️ to be revalidated" notes scattered through the document.
>
> The prompts are in English (they work better) and ready to paste into a new Claude Code session.

---

## 1. Common rules for all agents

Each section must be executed in a **separate agent session**, on a **dedicated branch**, and follows
these rules (they are repeated in the prompts, but always apply):

1. Read `CLAUDE.md` and the indicated documents **before** touching the code — `CLAUDE.md` is the
   source of truth on the current state of the code; this plan is the target/intent.
2. The pipeline is in production (it feeds an active Power BI dashboard on the QL tables). No file
   under `PIPELINE_ROOT_PATH` may be touched. No big-bang: every section leaves the pipeline working.
3. From section S3 onwards, the **golden-master suite is the acceptance gate**: `pytest` green
   before starting and at the end, byte-identical outputs except where the section states otherwise.
   If a golden diverges unexpectedly: stop and reconcile, never "update" the goldens to
   make the test pass.
4. Small, atomic commits (one per migrated file/module); syntax verified with
   `python -c "import ast; ast.parse(open('<path>').read())"` when it cannot be run.
5. In the final summary: what changed, how it was verified, what was left out.

---

## 2. Concise diagnosis (why this plan)

### Implementation debts
- **Import-time side effects**: CONFIRMED still real (verified 2026-09-14). At module level
  (outside functions), `rawdata_fetch.py:22`, `transform_rawdata.py:33` and `ql_sync.py:44`
  all call `pipeline_utils.load_project_info(...)` (Excel read of the masterfile) on a mere
  `import`; `powerbi.py:9` bakes the PBI webhook URL at import instead of re-reading it inside
  `powerbi_refresh()`. `main.py` imports these three modules lazily inside `main()` precisely to
  work around the problem — but its own `setup_logging()` (line 56) runs at import time, not inside
  `main()`. No module is importable without the folder tree. Zero testability.
- **`pipeline_utils.py` god-module**: registry, dates, I/O, hashing, eval table, code — all together
  (CONFIRMED 1233 lines at 2026-09-14, up from 852 in July 2026).
- **Fragile CSV state**: queue rewritten in full for every item without atomicity in several places;
  `FileLock` with a TOCTOU race, not crash-safe (confirmed still present: see the gotcha "`FileLock`
  doesn't clean up on crash" in `CLAUDE.md`); `pop()` does not mark the in-flight item (confirmed: gotcha
  "`TransformationQueueManager.pop()` has no processing marker" in `CLAUDE.md` — **this debt is
  still real today**, it was not resolved by the QL refactor).
- **No DSL validation**: malformed config → silent `{}` (confirmed still true in
  `CLAUDE.md`: "There is no schema validation on this JSON: a malformed config silently becomes
  `{}`"); contracts = untyped dicts; transformer errors via `stats["transform_error"]` by
  convention.
- **Duplication in the transformers**: ~40-50% mechanical duplication estimated in 2026-07 across the
  `mod_*.py` modules (⚠️ to be revalidated quantitatively, but the parallel-module structure has not changed).
- **Windows-coupled config**: default `C:\` in paths (still true, by design — Postgres/S9 will
  remove them). **RESOLVED for the dotenv part**: confirmed that `.env` is today resolved relative to the
  repo root (`config.py:7-9`, `Path(__file__).resolve().parent.parent / ".env"`), not to the CWD —
  this part of the debt no longer exists, S5 must not redo it, only preserve it in `Settings`. Excel
  COM for `--project-sync` remains Windows-only by design. CSV `utf-8-sig`.

~~**Duplicated Mode API client between `queue_lookup.py` and `project_lookup.py`**~~ — **RESOLVED in the
real code**, no longer a debt: `pipeline_lib/lookups/mode_client.py` now exists as the single
REST/Mode implementation, with `queue_lookup.py`/`project_lookup.py`/`objective_cache.py` as thin
users (see `CLAUDE.md` §"Mode Analytics client"). The equivalent item in S7 should therefore be skipped or
reduced to a conformance check, not rewritten from scratch.

~~**CTE boilerplate copied across ~30 SQL templates**~~ — **RESOLVED/SUPERSEDED**: the entire legacy
OLAP layer (`olap_sync.py`, `queryrun.py`/SafeDict, the ~30 `smr_*.sql` templates) was **removed from the
repository in 2026-08**, not refactored. In its place there is now a much smaller and
already de-duplicated set of DuckDB templates (`pipeline_lib/sql/levels/*.sql`, 4 fact + 6 level, rendered with a
strict renderer in `runner.py`) — see §"SQL templates" in `CLAUDE.md`. The sections that proposed
deduplicating the legacy OLAP (S15, and parts of S9/S13) are superseded by this fact, not only by the
proposed UQA design here.

### Design debts (structural changes still to be made)
- **Snapshot/diff → per-file ledger**: the "last two snapshots" diff is still today a home-grown CDC
  (`rawdata_fetch.generate_rawdata_snapshot`/`compare_rawdata_snapshots`), with implicit state
  and unbounded CSV growth. A real debt, not resolved by the QL refactor. Replaceable by a
  per-file table (`current_hash` vs `processed_hash`): idempotent by construction.
- **Materialisation tracking outside the queue**: in the real code today the QL
  sync tracking lives as a `ql_sync` column on `transformation_queue.csv` (values `""`/`true`/`failed`/
  `no_parquet`/`aggregate`/`skipped_backfill`, see `CLAUDE.md` §"Queue tracking") — not in the
  "per-partition report_state" design that this plan proposed for the legacy OLAP (now removed). The
  underlying problem (derivation state bolted onto the queue row instead of a real
  per-partition table) remains valid as a debt, but S9 must be re-read replacing "OLAP dirty-partition" with
  "QL sync per (project, week, level)".
- **Explicit transformation pipeline**: today the load→preprocess→transform→enrich→eval→write flow
  is still spread across several files (`transform_rawdata.py`, `dispatcher.py`) and communicates by mutating
  shared dicts. A real debt, not resolved.
- **Undocumented masterfile statuses**: the live masterfile may also contain `Blocked - Issue`,
  `In Progress`, `Unknown`; the code excludes only Hidden/Deprecated, so these are
  processed as active (some with an empty config → will fail silently at transform). ⚠️ to be
  revalidated with an updated census of the live masterfile. Explicit handling proposed in S7.

### Specific bugs (CONFIRMED 2026-09-14, ready for S1)
> The legacy OLAP layer cited in two of the original items (`smr_workflow_multi.sql`,
> `query_map_info.py`) was removed entirely from the repository in 2026-08 — those items
> were dropped from this list because the files no longer exist. All the items below were
> re-verified line by line in the real code.
- `rawdata_fetch.py:192` — bare `raise` with no active exception (inside `scan_rawdata_project_folder`,
  when `project_config` is empty and the project is active). Raises `RuntimeError: No active
  exception to re-raise` if no exception is in progress.
- `queues.py:139` (moved from 125) — `SnapshotManager.get_snapshot_item` broken: it uses the variable
  `snapshot_id` (never defined in scope, the parameter is called `item`) at line 148 → certain `NameError`
  if called. No callers in the whole repo.
- `mod_uqd.py:505-506` / `535-536` — `result` built twice; the first construction (505-506) is
  dead, between the two only `rater_labels_pivoted`/`auditor_labels_pivoted` are used.
- **Non-atomic queue rewrites**: CONFIRMED on all write methods of
  `TransformationQueueManager` — none uses the atomic pattern. All write with
  `df.to_csv(self.filepath, index=False)` directly on the live file: `pop` (line 358),
  `complete_transform` (402), `mark_ql_sync` (426), `reset_ql_sync` (445),
  `mark_ql_backfill_skipped` (468). By comparison, `SnapshotManager.prune` (186-188) in the same
  file correctly uses a tmp-file + `os.replace()` — this is the pattern to replicate on the other five.

### What is preserved
- The model of independent stages that can be re-run individually.
- The canonical **eval table** schema (`EVAL_DTYPES` in `pipeline_lib/config.py` — renamed from
  `UQ_V2_DTYPES`/"UQv2" in the 2026-08 refactor) and atomic Parquet writes.
- DuckDB as the embedded derivation/report engine on the Parquet files (today: the QL table ladder via
  `pipeline_lib/sql/levels/`).
- The config-driven DSL in the Excel masterfile (with validation added).

---

## 3. Target architecture

| Decision | Choice |
|---|---|
| Role of Postgres | State and orchestration: project registry, **file ledger**, work claims, QL sync state (the equivalent of the old "report_state" but per QL level, not per OLAP report), run logs. It is not a data warehouse: the data stays Parquet. |
| Report engine | DuckDB on the Parquet files (eval table + QL ladder). No rewrite in the Postgres dialect. No new "UQA" aggregate schema is introduced: what the UQA was meant to solve (unifying granular and PREAGGREGATED projects) is already solved in the real code by the QL ladder — see `CLAUDE.md`. |
| Excel masterfile | Remains the authoring interface; the `registry-sync` stage validates it (pydantic, fail-fast per project) and materialises it in Postgres. `--project-sync` (Excel COM) remains a Windows-only utility outside the container. |
| Data paths | A single canonical multi-level schema: the **eval table** (level 0, granular) + the **QL table ladder** (levels 1-6 plus `ql-stream`), already derived via DuckDB in the current code. The container runs exactly this pipeline, it does not introduce a parallel one. |
| SharePoint exchange on EC2 | `rclone` sidecar: sync-in raw → run → sync-out output. Contract with the Data team (SharePoint→Databricks) unchanged. |
| Scheduling | cron/systemd timer (or equivalent in a container) launching `python main.py --auto`; run logs in Postgres. |
| Secrets | Env vars from AWS SSM/Secrets Manager; rotation of the Mode credentials and the PBI webhook at migration. |

### Target repository layout

```
quality_pipeline/
├── pyproject.toml
├── Dockerfile
├── docker-compose.yml              # pipeline + postgres for local development
├── migrations/                     # numbered SQL + minimal runner
├── src/qpipeline/
│   ├── cli.py                      # typer: snapshot|transform|ql|pbi|registry-sync|migrate|run --auto
│   ├── settings.py                 # pydantic-settings, fail-fast, no C:\ defaults
│   ├── models/                     # ProjectMetadata, DSL (union on "module"), TransformResult
│   ├── registry/                   # Excel loader → validation → project table
│   ├── state/                      # Postgres repos: ledger, ql_sync_state, runs (psycopg3)
│   ├── stages/                     # scan.py, transform.py (step pipeline), ql.py, publish.py
│   ├── transformers/
│   │   ├── core.py                 # shared steps (info columns, clean id/date, output assembly)
│   │   ├── strategies/             # outcome.py, multi_unpivoted.py, pivoted.py, rubric.py
│   │   ├── sources/                # uqd.py, cvs.py, halo.py, gala.py (thin adapter)
│   │   ├── adhoc/                  # mod_<project_id>.py (config + hook)
│   │   └── preaggregated/          # engine + per-project reshape module (ex "aggregate/")
│   ├── ql/                         # the current pipeline_lib/sql/levels/ templates, ported to the new layout
│   └── io/                         # storage/fs helpers, mode_client.py
├── tests/                          # golden harness + fixtures
└── tools/                          # ex utils/ + project_sync_windows.py + migration scripts
```

### Production flow (EC2)

```
SharePoint (raw exports)
   │  rclone sync-in
   ▼
/data/rawdata ──► container qpipeline ──► /data/pipeline (Data_Tables: eval + QL parquet/csv)
                        │    ▲                   │  rclone sync-out
                        ▼    │                   ▼
                   Postgres (state)         SharePoint ──► Data team ──► Databricks
                                                 │
                                                 └──► Power BI (webhook refresh unchanged, reads Data_Tables/csv)
```

---

## 4. Section map

```
Wave A (immediately, independent):  S1 hygiene+bugfix (items confirmed line by line on 2026-09-14, ready for execution)
Wave B (prerequisite for everything): S3 golden harness  ← ⚠️ to be rewritten: comparison against the current eval table + QL ladder, no longer against OLAP/queryrun (removed)
Wave C (foundations):               S4 src layout → S5 settings/lazy-init → S6 logging
Wave D (models):                    S7 typed registry → S8 transform contract
Wave E (state):                     S9 Postgres (ledger + claim + QL sync state + runs)
Wave F (transformers):              S10 shared core → S11 generic strategies → S12 rubric family
                                    → S13 explicit step pipeline
Wave H (deploy):                    S17 Docker → S18 rclone/EC2 runbook
```

> **Removed in this revision**: the old S2 (CQR/SPOTCHECK — already removed from the repo, a dedicated
> section is no longer needed) and the whole Wave G (S14 UQA schema, S15 reports on UQA, S16
> PREAGGREGATED projects → UQA): the unification of the granular/PREAGGREGATED paths that they proposed has already
> happened in the real code, with a different design (the QL table ladder), independently of this
> plan. There is no longer any unification to do in that direction.

| Sec. | Content | Model | Risk | Depends on |
|---|---|---|---|---|
| S1 | Dead code + bugfix (verified line by line on 2026-09-14, ready for execution) | Sonnet | Low | — |
| S3 | Golden-master harness (⚠️ to be rewritten against eval+QL, not OLAP) | Opus | Medium | S1 |
| S4 | pyproject + src layout | Sonnet | Low | S3 |
| S5 | Pydantic settings + no import side effects | Opus | Medium | S4 |
| S6 | Unified logging | Sonnet | Low | S5 |
| S7 | Typed registry + DSL validation (the single Mode client already exists, see §2) | Opus | Medium | S5 |
| S8 | Typed transformer contract | Sonnet | Low | S7 |
| S9 | State on Postgres (ledger, claim, QL sync state, runs) | Opus | Medium | S7 |
| S10 | Shared transformer steps | Opus | **High** | S3, S8 |
| S11 | mod_generic → strategies | Opus | **High** | S10 |
| S12 | Rubric family (HALO/GALA) + adhoc | Opus | **High** | S10 |
| S13 | Explicit-step transformation pipeline | Opus | Medium | S10–S12 |
| S17 | Dockerfile + compose + Linux compat | Opus | Medium | S5, S9 |
| S18 | rclone/EC2 runbook + secrets | Opus | Low | S17 |

---

## 5. Sections

### S1 — Hygiene: dead code + bugfix · Sonnet

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch chore/hygiene.
Read CLAUDE.md first. Production ETL pipeline, no test suite yet: make ONLY the changes below
(all confirmed against the code as of 2026-09-14; line numbers may have drifted slightly since,
re-check before editing). Verify each edited file with
python -c "import ast; ast.parse(open('<path>').read())".
One commit per numbered item. If grep finds a caller for anything marked unused, leave it and
note it in the summary instead of deleting.

DELETIONS (verified unused):
1. pipeline_lib/project_transformers/"tmp_mod_quiz copy.py" — entire file (old fork of
   mod_halo.py; filename contains a space so it cannot be imported; no importers).
2. pipeline_lib/pipeline_utils.py — large commented-out blocks (hash_directory_metadata,
   hash_dir, generate_rawdata_report, extract_zip_file); locate by grep, line numbers drift.
3. pipeline_lib/queues.py — SnapshotManager.get_snapshot_item (line 139, references an
   undefined `snapshot_id` at line 148 instead of its own `item` parameter — guaranteed
   NameError if ever called; confirmed zero callers repo-wide) and
   TransformationQueueManager.append_df after confirming no callers.
4. pipeline_lib/pipeline_utils.py — unused `hasher` locals in hash_header and hash_file.

BUGFIXES (minimal, no behaviour change beyond the fix):
5. pipeline_lib/rawdata_fetch.py:192: bare `raise` with no active exception, inside
   scan_rawdata_project_folder when project_config is empty and the project is active (today
   raises "RuntimeError: No active exception to re-raise" instead of a meaningful error).
   Replace with raise ValueError(...) carrying a message describing the real condition.
6. pipeline_lib/project_transformers/mod_uqd.py:505-506: `result` built once here and discarded,
   rebuilt at 535-536 (the one actually used) — remove the dead first construction; only
   rater_labels_pivoted/auditor_labels_pivoted are used in between.
7. pipeline_lib/queues.py — ALL of TransformationQueueManager's whole-file rewrites are
   non-atomic (confirmed): pop (line 358), complete_transform (402), mark_ql_sync (426),
   reset_ql_sync (445), mark_ql_backfill_skipped (468) — each does
   df.to_csv(self.filepath, index=False) directly on the live file (crash = truncated queue).
   Make each atomic with the tmp-file + os.replace pattern SnapshotManager.prune already uses
   (lines 186-188 of the same file). Keep locking and semantics identical.
```

### S3 — Golden-master harness (prerequisite for everything) · Opus

> ⚠️ **This section must be rewritten before being executed**, not just updated: its original STEP 2
> compared the output against the OLAP report layer (`queryrun.py`/`olap_sync.py`,
> `smr_*.sql` templates), which no longer exists in the repository (removed 2026-08). The comparison must be made
> today against the **eval table** (level 0 parquet, unchanged in principle) and against the **QL tables**
> produced by `ql_sync.py`/`pipeline_lib/sql/levels/` (6 levels + `ql-stream`, see `CLAUDE.md` for the
> schema). The per-project fixture lists (STEP 1) presumably remain valid as an outline
> — verify that the cited projects still exist and have not been deprecated/renamed in the
> masterfile — but fixtures must also be added that exercise the QL levels and the
> PREAGGREGATED path (renamed from "AGGREGATE" in 2026-08; the old section below still uses the
> legacy name "AGGREGATE" and must be corrected).
>
> **Fixture census redone on 2026-09-14** on the live masterfile: 3 of the projects in the old
> 2026-07-09 census have disappeared ENTIRELY from the masterfile (rows removed, not just
> deprecated) — `a01TR00000ZeU3KYAV` (Falcon Creator Content, covered UQD multi),
> `a01TR00000Eb8K1YAJ` (MAdLlama), `a01Hs00001ocUa0IAE` (Clickbait V2, covered CVS). They must be
> replaced with other active projects covering UQD-multi and CVS before the
> fixtures can be built. The Calathea project uses segments `1`/`2` (not `n1`/`n2`, that was only an informal
> notation in the original census). The masterfile today has just one Hidden/Deprecated row in total
> (Chive segment 1) — the real practice seems to be removing the row
> rather than marking it Deprecated, useful to know for STEP 1d. Bonus: a real case of a
> non-canonical status already exists that can be used in place of the synthetic "Blocked - Issue" project planned
> at point (d) below — `a01TR000011RENbYAO-1` (Waxmallow, ADHOC segment) is currently in status
> **"In Progress"**.

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch test/golden-harness.
Read CLAUDE.md, docs/pipeline.md, docs/project-objective-plan.md and docs/dsl-reference.md first.

Goal: a pytest golden-master harness that captures CURRENT transform + QL-sync behaviour, so the
refactor can prove behavioural equivalence. Do NOT modify pipeline code except where strictly
needed to inject paths (prefer monkeypatching pipeline_lib.config constants).

STEP 1 — Fixture extraction (tools/make_fixtures.py, re-runnable):
Re-run a fresh census of the LIVE masterfile (project_master_list.xlsx under PIPELINE_ROOT_PATH,
READ-ONLY, never write to it or to RAWDATA_ROOT_PATH) to pick one representative active project
per transformer module (HALO, GALA, UQD audit, UQD multi, CVS, GENERIC audit/multi/outcome, ADHOC,
PREAGGREGATED) and per base (halo/multi/audit/ordm) — the specific project IDs and weeks from the
2026-07-09 census in an earlier version of this plan are likely stale (projects get deprecated);
verify each is still active and has recent data before using it.
Processing rules:
a) SAMPLE large files to a few thousand rows (deterministic: first N after sorting), keeping
   every distinct label/queue/vendor_tag value present so transformer branches are exercised.
b) ANONYMISE deterministically (stable mapping, seeded hash): rater/auditor/actor IDs → fake
   digit-only IDs >10 digits (id_format_check requires >10 digits, no 'e'/'E'!), emails →
   fake emails, free-text content columns → short placeholder text. Keep dates, labels,
   scores, statuses, structural columns INTACT — they drive the logic. Preserve each file's
   original header row exactly (dataset-type detection matches on headers).
c) SYNTHETIC fixtures (no real project exists) for any DSL branch not covered by a real project:
   invent tiny projects with valid DSL configs per docs/dsl-reference.md and hand-crafted CSVs.
d) Build tests/fixtures/project_masterfile_test.xlsx ("Project List" sheet, _-prefixed
   columns) with one row per fixture project: copy each real project's _project_config VERBATIM
   from the live masterfile; add the synthetic projects; add ONE extra row with status
   "Blocked - Issue" and empty config (documents current behaviour for undocumented statuses).
e) .gitignore currently ignores *.csv globally — add exceptions (!tests/**/*.csv) so fixtures
   and goldens are committed.

STEP 2 — Harness:
1. conftest.py: builds a temp RAWDATA/PIPELINE tree matching docs/pipeline.md
   (WE YYYY.MM.DD folders), copies fixtures in, monkeypatches config path constants BEFORE
   importing stage modules (they read config and the masterfile at import time — import them
   lazily inside tests).
2. test_transform_golden.py: run the transform path end-to-end per fixture project (drive it
   through the queue like the real pipeline does) and compare the resulting eval parquet against
   tests/golden/<project>/*.csv as canonicalised CSV (rows sorted, columns sorted, floats
   rounded to 9 decimals, NA normalised). Provide an update-golden mechanism (env var or
   pytest flag) to (re)record.
3. test_ql_golden.py: run `ql_sync.ql_sync` (or the equivalent PREAGGREGATED path) for every
   fixture project and compare each produced QL table (ql-label through ql-project, plus
   ql-stream where applicable) against tests/golden/<project>/ql-<level>.csv, canonicalised the
   same way. Cover at least one project per base (halo/multi/audit/ordm) and the PREAGGREGATED
   engine's declared-vs-rolled-up levels.
4. tests/README.md: how to add a fixture project, how to re-record goldens, anonymisation
   guarantees.
Constraints: never write outside the repo and tmp_path; must run on Windows today and Linux
later (no pywin32 paths; skip project_lookup entirely). Record goldens on this branch; suite
green before finishing. Add requirements-dev.txt with pytest. Summarise coverage and
explicitly list what is NOT covered (snapshot/enqueue logic, Mode API lookups).
```

### S4 — pyproject + src layout · Sonnet

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/src-layout.
Read CLAUDE.md. Run pytest (golden suite) at start and at end — must be green both times.

Mechanical package conversion, zero logic changes:
1. pyproject.toml (setuptools or hatchling): name qpipeline, Python >=3.11. Runtime deps from
   requirements.txt into [project.dependencies]; move streamlit/altair/pydeck/vulture/GitPython
   to optional extras ([client]/[dev]); pywin32 to a [windows] extra with a
   sys_platform=='win32' marker.
2. Move pipeline_lib/ → src/qpipeline/ preserving structure; rewrite every import
   (pipeline_lib.X → qpipeline.X) repo-wide including main.py, sql_client.py, tests/, utils/.
3. main.py stays at repo root as a thin shim; move its argparse logic verbatim into
   src/qpipeline/cli.py with [project.scripts] qpipeline = "qpipeline.cli:main".
4. Rename utils/ → tools/ (note: files matching tmp_* are gitignored — move them on disk too).
5. pip install -e .[dev] succeeds; pytest green.
Two commits: (a) pyproject, (b) move + import rewrite.
```

### S5 — Pydantic settings + removal of import-time side effects · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/settings-lazy-init.
Read CLAUDE.md and docs/pipeline.md. Golden tests green before and after. No behaviour change.

A) src/qpipeline/settings.py — pydantic-settings Settings class: rawdata_root_path,
   pipeline_root_path (Path, REQUIRED, no C:\ defaults), pbi_refresh_webhook_url (optional),
   mode_username/mode_password/mode_report_token (optional SecretStr), plus placeholders used
   later: state_backend ('csv'|'postgres', default 'csv'), postgres_dsn (optional).
   Check first whether `.env` is already resolved relative to the repo root (CLAUDE.md claims
   this was already fixed) rather than the CWD — if so, this task only needs to preserve that
   behaviour in Settings, not fix it.
   config.py keeps exporting the same constant NAMES (derived paths, DATASET_HEADER,
   EVAL_DTYPES, BASE_CODE_MAP, START_DATE_DEFAULT, OUTPUT_*) computed from Settings, so
   downstream modules don't change in this task.
   queue_lookup.py / project_lookup.py / objective_cache.py currently read MODE_* env vars —
   point them at Settings instead (verify current behaviour first; CLAUDE.md documents a single
   shared mode_client.py, this is a smaller change than the original plan assumed).

B) Remove import-time side effects:
   - rawdata_fetch.py, transform_rawdata.py, ql_sync.py each instantiate queue managers and/or
     call load_project_info (an Excel read!) at module import — verify which ones still do this.
     Move inside entry-point functions or functools.lru_cache accessors (masterfile read at most
     once per process).
   - powerbi.py bakes the webhook URL at import — read inside powerbi_refresh().
   - cli.py: setup_logging() inside main(), not at import.
   - Add a test asserting `import qpipeline.transform_rawdata` succeeds in an empty tmp cwd
     with no masterfile present.
Verify: golden suite green + a real `python main.py --snapshot` smoke run against live paths.
Summarise the new config surface (every env var, required/optional, default).
```

### S6 — Unified logging · Sonnet

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/logging.
Read CLAUDE.md. Golden tests green before and after.

Nearly every function both print()s and logger.info()s the same line; stage banners are
print-only. Needed for Docker (stdout = log stream):
1. logging_config.setup_logging(): keep the rotating file handler, ADD a stdout StreamHandler
   (format: %(asctime)s %(levelname)s %(name)s: %(message)s).
2. Remove ALL print() from src/qpipeline/ (cli included): keep the logger call where both
   exist; otherwise convert print → logger at a sensible level (info=progress,
   warning=skips/fallbacks, error=failures).
3. DO NOT touch the strings composed for the per-file ingestion report .txt
   (generate_report in transform_rawdata.py) — those are file content, not logging.
4. sql_client.py and tools/ out of scope.
Commit per file; pytest at the end.
```

### S7 — Typed registry + DSL validation · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/typed-registry.
Read CLAUDE.md, docs/dsl-reference.md (FULL formal spec of _project_config) and
docs/dsl-authoring-guide.md. Golden tests green before and after.

Note: the Mode API client duplication this section originally targeted has ALREADY been fixed in
the current code (a single pipeline_lib/lookups/mode_client.py is the sole implementation; other
lookup modules are thin users) — do not redo that work, just verify it and move on.

Goal: typed, validated project registry — malformed configs must fail LOUDLY per-project
(today malformed JSON silently becomes {} and dies later at transform time).

1. src/qpipeline/models/project.py:
   - ProjectConfig: pydantic discriminated union on "module" (HALO, GENERIC, UQD, CVS, GALA,
     ADHOC, PREAGGREGATED — the legacy DSL value "AGGREGATE" is canonicalised to "PREAGGREGATED"
     before dispatch in the current code; SPOTCHECK was removed entirely, it no longer exists)
     with per-module module_config sub-models mirroring docs/dsl-reference.md exactly (keys,
     defaults). ConfigDict(extra='allow') + a warning listing unknown keys, so undocumented-but-used
     keys don't break loading.
   - ProjectMetadata: fields currently produced by pipeline_utils.get_project_metadata: ids,
     names, status, is_active, raw_folder_name, start/end dates, target normalised to 0-1 float,
     methodology, metric, data_type, base, config. CONFIRMED target resolution today: the
     masterfile column `_project_target` (old name) is gone, but pipeline_utils.get_project_target
     (lines ~272-298) still reads a `project_target` column from the masterfile and is used as a
     FALLBACK by ql_sync.py:174 when the objective/target cache doesn't resolve — model both paths
     (cache first, masterfile fallback), don't assume cache-only. Add a cached compiled
     files_filter regex property: CONFIRMED rawdata_fetch.py:208 compiles the regex and
     rawdata_fetch.py:215-216 mutates the shared project_config dict in place
     (project_config['files_filter_regex']/['files_filter_pattern']) — remove that mutation.
2. src/qpipeline/registry/loader.py: load_projects(masterfile_path) -> list[ProjectMetadata].
   Absorbs load_project_info + get_project_metadata + related helpers. On validation error for
   one project: log a clear error (project_id + offending field), EXCLUDE it, continue; report
   all invalid projects at the end of loading. Never abort the whole run for one bad row.
   STATUS VOCABULARY: re-census the live masterfile for non-canonical statuses ("Blocked - Issue",
   "In Progress", "Unknown", etc. — only Hidden/Deprecated are excluded today, so these are
   silently processed as active). Model status as an enum with an explicit policy: keep processing
   them (current behaviour) but log a warning per project with a non-canonical status; make the
   accepted set a single constant so tightening it later is a one-line change.
3. Migrate callers (rawdata_fetch, transform_rawdata, ql_sync, preaggregated_engine, dispatcher,
   transformers) to the typed objects; give ProjectMetadata a .module_config property; keep a
   .to_dict() escape hatch so ADHOC modules keep working unchanged.
4. tools/validate_masterfile.py: loads the LIVE masterfile through the new loader, prints a
   per-project OK/error table. Run it against the real masterfile; where real projects have
   quirky-but-working configs, loosen the models minimally and document each loosening.
Golden suite green + validate_masterfile output in the summary.
```

### S8 — Typed transformer contract · Sonnet

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/transform-contract.
Read CLAUDE.md and docs/pipeline.md §Transformer Modules. Merge refactor/typed-registry first.
Golden tests: byte-identical before/after.

Modules currently signal failure by setting stats["transform_error"] and returning an
empty/None DataFrame. Replace with a typed contract, ZERO logic changes:
1. src/qpipeline/models/transform.py: class TransformError(Exception) with .reason and
   .stats; @dataclass TransformResult(df: pd.DataFrame, stats: dict).
2. In each mod_*.py, replace every `stats["transform_error"] = ...; return empty/None, stats`
   early-exit with `raise TransformError(reason, stats)`. Grep transform_error to be
   exhaustive — mod_generic.py alone has many such paths.
3. dispatcher.process_dataframe catches TransformError and converts it to the exact shape it
   returns today (df=None + stats containing transform_error) so transform_rawdata.py's
   failed-item handling and ingestion reports are untouched.
4. Modules return TransformResult; dispatcher adapts.
Golden suite byte-identical. Add one fixture with a deliberately broken config asserting the
failed-item path still marks the queue item failed with the same transform_info keys.
```

### S9 — State on Postgres: per-file ledger, claim, QL sync state, runs · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch feat/postgres-state.
Read CLAUDE.md, docs/pipeline.md (§Queue Management), pipeline_lib/queues.py and
pipeline_lib/rawdata_fetch.py IN FULL first. Golden tests green throughout (backend csv stays
default).

Goal: replace the snapshot-pair/CSV design with a per-file LEDGER in Postgres, behind a
repository interface; CSV backend remains available until cutover.

Design rationale (agreed): today change detection = diff of the LAST TWO full snapshots
(unbounded append-only CSV, fragile pairing, no explicit "processed" state). Target: one row
per physical file with current vs processed hash — "needs work" is a WHERE clause,
idempotent by construction. QL-sync tracking moves out of the queue's ql_sync column into a
dedicated dirty-partition table (this replaces the old "OLAP tracking" framing of this section —
there is no OLAP layer left, but the same structural problem exists for the ql_sync column today).

1. docker-compose.yml: postgres:16 service, named volume, env-driven credentials (local dev).
2. migrations/ with numbered SQL files + minimal runner (qpipeline/state/migrate.py applying
   files not yet in schema_migrations; no Alembic). 001_initial.sql:
   - project: materialisation of ProjectMetadata + config jsonb + loaded_at (refreshed by a
     new `qpipeline registry-sync` CLI command).
   - file_ledger: id bigserial PK, project_id text, data_week date, filename text,
     current_hash text, current_seen_at timestamptz, processed_hash text,
     processed_at timestamptz, state text CHECK (state IN
     ('pending','processing','transformed','failed')) DEFAULT 'pending',
     transform_info jsonb, output_files jsonb, content_weeks jsonb, updated_at,
     UNIQUE (project_id, data_week, filename).
   - ql_sync_state: project_id, reporting_week date, ql_level text, input_fingerprint text,
     generated_at timestamptz, ok bool, PK (project_id, reporting_week, ql_level).
   - pipeline_run: id, stage, started_at, finished_at, ok bool, summary jsonb.
3. src/qpipeline/state/: LedgerRepo + QlSyncStateRepo + RunRepo (psycopg3, plain SQL, short
   transactions). Claim must be REAL: UPDATE ... SET state='processing' WHERE id = (SELECT id
   FROM file_ledger WHERE state='pending' AND current_hash IS DISTINCT FROM processed_hash
   ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING * — fixes the documented
   double-processing hazard (`TransformationQueueManager.pop()` has no "processing" marker today).
4. Stage adaptation behind a backend switch (Settings.state_backend):
   - scan stage: keep the fast folder-hash short-circuit from rawdata_fetch, then upsert
     per-file rows into the ledger (current_hash/current_seen_at). Enqueue disappears as a
     separate stage: "pending work" is derived. Keep the CSV code path working when
     backend='csv' (the old snapshot+queue flow) — do not delete it in this task.
     WINDOW TOLERANCE (agreed with the sliding-window sync design, see S18): on EC2 only the
     most recent ~13 weeks of raw data are on local disk. A ledger row whose file is no longer
     present on disk must NOT be treated as changed, deleted or reprocessable — it simply
     stops receiving current_seen_at updates and its history stays intact. Scanning must
     iterate what exists on disk, never assume every ledger row has a backing file.
   - transform stage: claim → process → mark transformed/failed (processed_hash=current_hash,
     transform_info/output_files/content_weeks as today). On success, mark the touched
     (project, reporting_week) partitions DIRTY by deleting their ql_sync_state rows.
   - ql stage: driven by dirty partitions (transformed ledger rows whose (project, week, level)
     lacks a ql_sync_state row) instead of the queue's ql_sync column; write ql_sync_state on
     success. Full QL regeneration = DELETE FROM ql_sync_state (expose as
     `qpipeline ql --reset[-project X]`, replacing reset_ql_sync).
5. tools/migrate_state_to_postgres.py: one-shot, idempotent: latest snapshot batch in
   snapshot_rawdata_folders.csv → ledger current_* fields (file_list cells are Python-repr →
   ast.literal_eval); transformation_queue.csv rows → processed_*/state/output fields
   (these cells are JSON). Cross-check counts and print a reconciliation table.
6. Tests: golden suite green with backend=csv; Postgres repo tests that SKIP cleanly when no
   PG is reachable, covering upsert, claim semantics and the concurrent-claim case (two
   connections claim different rows).
FLAG in the summary (user must verify before cutover): does Power BI or the Data team consume
snapshot_rawdata_folders.csv / transformation_queue.csv directly from the share? If yes we
need a CSV export step post-cutover.
```

### S10 — Shared transformer steps · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/transformer-core.
Read CLAUDE.md, docs/dsl-reference.md, then ALL transformer modules IN FULL
(dispatcher, transformer_utils, mod_generic, mod_halo, mod_gala, mod_uqd, mod_cvs, the ADHOC
modules present today — mod_spotcheck no longer exists, removed in 2026-08).
Golden tests byte-identical: run after EVERY module migration; if a diff appears STOP and
reconcile, never adjust goldens.

Prior analysis (2026-07, re-verify): ~40-50% mechanical duplication. Extract into
src/qpipeline/transformers/core.py (new module; may call transformer_utils):
1. resolve_info_columns(df, rules, overrides, stats): the INFO_COLUMN_RULES fallback loop
   duplicated in mod_halo and mod_gala. Parametrised by the rules dict (each module keeps its
   own rules constant).
2. clean_ids_and_dates(df, id_cols, date_col, stats): the convert_tricky_date → null-count →
   filter → id_format_check → mask → stats["skipped_invalid_id"] → filter sequence duplicated
   across multiple modules. DIFF all occurrences first; support their variations (optional
   auditor_id, hashed job_id) via parameters, not copies.
3. assemble_long_output(...): the to_long → add_binary_flags → add_responses_match → weight
   tail shared by mod_cvs and mod_uqd.
4. transform_entrypoint decorator: the stats-init/row-count wrapper duplicated in every module.
5. extract_labels: identical in mod_cvs and mod_uqd.
6. Any other verified near-duplicate helper pairs found by diffing the modules.
Migrate one module per commit. Do NOT restructure mod_generic's methodology branches here
(next section) — only swap its duplicated blocks for core calls.
```

### S11 — mod_generic → strategies · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/generic-strategies.
Merge refactor/transformer-core first. Read docs/dsl-reference.md fully, then mod_generic.py
in full. Golden tests byte-identical is the acceptance gate — the fixtures MUST cover all
four paths (audit-pivoted, multi-pivoted, multi-unpivoted, outcome) plus the
agreement/disagreement auditor_column_type subcases; if a path lacks a fixture, add it FIRST
and record its golden under the CURRENT code.

mod_generic.generic_transform fuses multiple methodologies in one large function. Restructure
into src/qpipeline/transformers/strategies/:
- common.py: the shared linear prefix (info_columns resolution, exclude_if pre-filter,
  excluded_labels, hash_job_id, reporting_week fallback).
- outcome.py, multi_unpivoted.py, pivoted.py (audit + multi pivoted stay together — they
  share the pivoted-labels machinery — splitting only at the genuine auditor/no-auditor
  divergence).
- mod_generic.transform remains the dispatcher-facing entry point delegating by methodology.
Preserve EXACT semantics, including as_boolish_series coercion rules and every stats counter
name (ingestion reports depend on them). One commit per extracted strategy, goldens after each.
```

### S12 — Rubric family (HALO/GALA) + ADHOC slimming · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/rubric-family.
Merge refactor/transformer-core first. Golden tests byte-identical before/after.

Part A — rubric: mod_halo.py and mod_gala.py contain near-identical rubric machinery
(generate_rubric heuristic → melt → norm_penalty → rubric_score); gala only prepends JSON→dict
answer parsing. Diff the two files carefully FIRST and list every genuine behavioural
difference in a comment block. Then extract src/qpipeline/transformers/strategies/rubric.py
parametrised by: input-preparation hook (gala's JSON parsing), info-column rules, and the
vendor-tag/audit-status correctness rule. mod_halo and mod_gala become thin adapters.

Part B — adhoc: CONFIRMED census as of 2026-09-14 — 5 ADHOC modules use the transform() contract
(the other 5 ADHOC-named modules are PREAGGREGATED reshape modules using generate_report(), out
of scope here — see S13 note): mod_a01Hs00001ocUa3IAE-0_Ogden.py,
mod_a01Hs00001ocUa3IAE-1_Ogden.py, mod_a01Hs00001ocUa8IAE-0_Conness.py,
mod_a01Hs00001ocUabIAE-0_Uolo.py, mod_a01TR000011RENbYAO-1_Waxmallow.py. For each that reuses the
standard column-map → clean → to_long → confusion/weight pattern, rewrite it on top of core.py +
strategies so each file is reduced to its custom mapping + a thin transform(). Leave modules with
a genuinely bespoke model as-is apart from core.py reuse already done in S10. Re-run
resolve_project_module()'s naming convention check before starting — this list drifts as projects
launch/retire.
One commit per part, goldens after each.
```

### S13 — Explicit-step transformation pipeline · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/transform-steps.
Merge S10-S12 branches first. Read transform_rawdata.py and dispatcher.py IN FULL.
Golden tests byte-identical before/after.

Today one file's flow (load → DSL preprocess → module transform → enrich → eval-table assembly
→ write) is smeared across transform_rawdata.py and dispatcher.py and communicates by MUTATING
shared dicts — verify current specifics (e.g. whether transform_rawdata still loads
roster/email files from disk and injects the dataframes into module_config, and whether
dispatcher still injects reporting_week and a raw_data_pretransform_json column). Config must
be immutable; enrichment data is an INPUT.

Restructure into src/qpipeline/stages/transform.py as an explicit, ordered step pipeline:
  load_raw → preprocess(dsl) → snapshot_raw_json → module_transform → enrich(roster, email)
  → compute_content_week → to_eval_row → write_parquet
1. Each step is a named function: (ItemContext) -> ItemContext, where ItemContext is a small
   dataclass holding df, ProjectMetadata, enrichment inputs (roster_df, email_map_df loaded
   by a dedicated step, NOT stuffed into module_config), the ItemReport, and output info.
2. ItemReport replaces the mutated stats dict: it collects the same counters/keys (the
   ingestion .txt report and ledger transform_info must come out IDENTICAL — golden-compare
   a generated ingestion report in the tests if not already covered).
3. dispatcher.py shrinks to pure module resolution (STANDARD_DISPATCHER + ADHOC import);
   its pre/post-processing moves into the named steps.
4. The PREAGGREGATED branch (canonicalised from the legacy DSL value "AGGREGATE" before
   dispatch) already writes directly into the QL ladder via preaggregated_engine.py in the
   current code — it does not need the rework this plan's old S16 proposed (that section has
   been removed, its premise — a separate UQA schema — no longer applies). Just make the
   branching explicit and documented at the top of this stage; do not change its behaviour here.
   (5 PREAGGREGATED reshape modules confirmed 2026-09-14: the three Churchill variants —
   ChurchillPriceandAvailability, ChurchillCorrectnessMedia, ChurchillStructured —,
   Stonecoalv43PD, and Teapot.)
5. INGESTION REPORT LOCATION: verify whether generate_report still writes the .txt reports
   NEXT TO the raw files (inside RAWDATA_ROOT, deleting older reports by glob) — CLAUDE.md
   confirms this is still the case ("Reports are written NEXT TO the raw files under
   RAWDATA_ROOT_PATH"). This is incompatible with the one-way EC2 inbound sync (S18). Move them
   to a reports/<project>/<week>/ area under PIPELINE_ROOT. Content stays IDENTICAL; only the
   destination changes. Update docs.
6. Public behaviour unchanged apart from point 5: same parquet outputs, same QL tables, same
   ledger/queue writes.
Commit per step extracted. Goldens after each commit.
```

### S17 — Dockerfile + compose + Linux compatibility · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch feat/docker.
Read CLAUDE.md, settings.py, docs/refactor-plan.md §3. Prerequisites merged: S5, S9.

1. Dockerfile: python:3.12-slim, multi-stage (wheels → runtime), non-root user, installs
   .[postgres] — NO windows extra. Verify project_lookup.py imports pywin32 lazily INSIDE the
   function so the module imports on Linux; the CLI must hide or clearly error --project-sync
   on non-Windows.
2. docker-compose.yml: qpipeline + postgres:16 + named volumes; bind mounts /data/rawdata and
   /data/pipeline; env_file for Settings. Entrypoint runs `qpipeline migrate` then the CLI;
   default command = help. Scheduling: a supercronic-based service (or documented host cron)
   running `qpipeline run --auto`.
3. Linux compatibility sweep: grep for hardcoded backslashes, C:\ paths, Path.resolve on
   Windows-shaped paths, utf-8-sig writes (keep utf-8-sig ONLY where the output is consumed
   by Excel/Power BI — the QL CSVs under Data_Tables/csv/ — and document each occurrence),
   filename characters invalid on either OS.
4. Smoke test: docker compose run with the golden fixture tree mounted and backend=postgres —
   full `run --auto` must complete and the golden comparison must pass on the produced outputs.
5. docs/deployment.md: image build, full env var reference (from Settings), volume layout,
   per-stage commands, migrations at startup.
```

### S18 — SharePoint sync (rclone) + EC2 runbook + secrets · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch feat/ec2-runbook.
Read docs/pipeline.md (filesystem contract) and docs/deployment.md. Mostly design + scripts,
no pipeline code changes.

Context: on EC2, raw exports arrive in SharePoint and outputs must return to SharePoint (the
Data team syncs SharePoint→Databricks; Power BI reads Data_Tables/csv on the synced dashboard
share). The pipeline stays filesystem-based.

1. docs/ec2-runbook.md — rclone-based sync layer:
   - rclone remote for SharePoint/OneDrive (document the app-registration/auth flow — flag
     that M365/IT involvement is needed and should be requested EARLY),
   - SLIDING WINDOW (agreed policy): EC2 mirrors only the most recent SYNC_WINDOW_WEEKS
     (default 13, configurable) of data in BOTH directions; full history stays on SharePoint
     and keeps flowing to Databricks via the DataOps sync, untouched.
   - inbound: raw document library → /data/rawdata, one-way, BEFORE each run, filtered to the
     window: the wrapper computes the window's week-ending Fridays and generates an rclone
     filter file of /<project>/WE YYYY.MM.DD/** include rules. A local prune step deletes WE
     folders older than the window from /data/rawdata (ledger rows for aged-out files remain
     as history — see S9 note). Note that the change-detection hash is name+size so recommend
     --track-renames and flag that same-size in-place edits are invisible (known limitation),
   - outbound: /data/pipeline/Data_Tables (the current output tree: parquet/ and csv/, per
     project/week — NOT the old c:\dashboard tree, which was retired in 2026-08 along with
     OLAP_Export/Data_Process/Data_Transformed/UniversalQualityV2) → dashboard library, one-way,
     AFTER the run, filtered to the partitions of the window (or, better, only the (project,
     week) partitions the run actually touched, read from pipeline_run summary); NEVER --delete
     (live Power BI dashboard and historical outputs behind it),
   - DECLARED LIMITATION to write in the runbook: raw files re-delivered for weeks OLDER than
     the window are not picked up by EC2. Escape hatch: temporarily raise SYNC_WINDOW_WEEKS or
     one-shot-sync a specific week folder, then run the pipeline.
   - INGESTION REPORTS: transform currently writes the per-file ingestion .txt reports NEXT TO
     the raw files (inside /data/rawdata) — incompatible with a one-way inbound sync. Relocate
     them to a reports/ area under /data/pipeline (small behaviour change; coordinate with S13
     if not already done there) or exclude *_report_*.txt from inbound sync and accept they
     stay EC2-local.
   - tools/run_cycle.sh: sync-in → qpipeline run --auto → sync-out → prune, per-step exit
     codes, flock against overlapping fires.
2. systemd service + timer units (or cron) with journald logging.
3. Secrets: source env vars from AWS SSM Parameter Store at boot (fetch script in
   ExecStartPre): postgres DSN, PBI webhook, Mode credentials, rclone config. State in the
   runbook that the current plaintext .env values (Mode password, PBI webhook signature) MUST
   be rotated at migration time.
4. EC2 provisioning checklist: sizing (pandas/DuckDB memory-bound — start t3.large/8GB), EBS
   for /data, security group (egress only: SharePoint/Graph, Mode API, PBI webhook; ingress
   none/SSM), Postgres choice (recommend RDS db.t4g.micro — state-only workload) vs container.
5. Document what does NOT move to EC2: --project-sync (Excel COM, manual Windows-side until
   the registry lives fully in Postgres) and sql_client.py (Streamlit, optional; can run in
   the container with a published port).
```

---

## 6. Open decisions (verify before the indicated section)

1. **(before S9)** Do Power BI or the Data team read `snapshot_rawdata_folders.csv`
   or `transformation_queue.csv` directly from the share? If so, keep a CSV export after the cutover.
2. ~~Is there still a parallel legacy Parquet output (`OUTPUT_LEGACY`)?~~ **CLOSED (2026-09-14)**:
   confirmed removed from the code; `docs/pipeline.md:316` explicitly states that the
   `OUTPUT_LEGACY`/`OUTPUT_UQV2` toggles no longer exist. No action required for S9 on this point.
3. **(before S17)** RDS vs Postgres in a container on EC2 (RDS db.t4g.micro recommended).
4. **(before S18)** Microsoft Graph app registration for rclone: involve IT/M365 early.
5. **(before S18)** Does the Data/Databricks team also want to consume the QL tables (parquet under
   `Data_Tables/parquet/`) in addition to the CSVs already synced, given that the existing SharePoint→Databricks sync
   would see them go through anyway?
6. **(independent of the code, if not already done)** Manually decommission the
   `CQR_ROOT_PATH` folder on SharePoint (if it still exists) and any scheduled consumers of the
   `cqr_*.xlsx` file — the CQR was removed from the code in 2026-08, but the SharePoint/ops side must be
   verified separately.
7. **(decided 2026-07-09)** EC2↔SharePoint sync with a sliding window of ~13 weeks (3 months):
   history stays on SharePoint and keeps flowing to Databricks via DataOps. Corrections
   to weeks outside the window require a temporary widening of the window.
8. **(noted 2026-08-06, to be evaluated for the new v2 code)** Polars instead of pandas for
   modules written from scratch in v2. NOT a retrofit of the existing code: the transformer contract is
   `pd.DataFrame` everywhere (dispatcher, `EVAL_DTYPES`, `mod_generic`'s `pd.NA` semantics), there is
   no test suite to cover the null/casting semantics differences, and the CPU-bound work
   (consensus/scoring/QL levels) already lives in multi-threaded DuckDB — the gain from a retrofit
   would be marginal against high risk. Where it does pay off in v2: multi-threaded CSV parsing,
   lazy/streaming to contain memory in containers, zero-copy Arrow interop with DuckDB
   (`con.register` accepts Polars frames). Note: Polars is not a lever for containerisation
   itself — the real blockers are Excel COM/pywin32 (masterfile) and state on SharePoint files,
   already addressed elsewhere in this plan.
