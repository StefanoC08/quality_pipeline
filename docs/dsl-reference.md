# Project Config DSL — Reference

## What is the DSL?

Every project registered in `project_master_list.xlsx` carries a `_project_config` column whose value is a **JSON string**. When the pipeline loads a project, it parses this string into a Python dictionary. That dictionary is the **Project Config DSL** — the single document that tells the pipeline:

- which raw files belong to this project (file filter),
- what dataset format to expect (dataset type),
- which transformation module to invoke (module),
- and exactly how that module should interpret and normalise the raw data (module config).

The DSL intentionally has no separate schema file; it lives inline in the project registry so that adding or reconfiguring a project never requires a code change.

---

## Top-Level Structure

```json
{
  "files_filter": { ... },
  "dataset_type": "<TYPE>",
  "module": "<MODULE>",
  "module_config": { ... }
}
```

| Key | Required | Description |
|---|---|---|
| `files_filter` | Yes | Filename pattern used to select relevant raw files from the week folder |
| `dataset_type` | Yes | Expected dataset format — validated against the file's actual column headers |
| `module` | Yes | Transformer module to invoke |
| `module_config` | Yes | Module-specific transformation instructions |
| `exclusion_roles` | No | Role values of the weekly rater exclusion file that mean "exclude" (list of strings, case-insensitive). Default `["training", "trainee", "in training"]`. Only used when the file has a role column. See [pipeline.md — Rater exclusion file](pipeline.md#rater-exclusion-file) |
| `requires_exclusion_file` | No | `true` adds a warning to the ingestion report when a week folder has no rater exclusion file. Default `false` |
| `min_instances_per_job` | No | Integer ≥ 1. Drops every job rated by fewer than N **distinct raters** from the transformer output (e.g. `2` keeps only jobs with 2+ multireview instances). Default: no filter. See [`min_instances_per_job`](#min_instances_per_job) |
| `objective_scope` | No | `{"name_contains": [...], "name_excludes": [...]}` — restricts the project objectives this **segment's** rows can resolve to (case-insensitive substrings of `project_objective_name`). Default: every objective of the Mercury project. See [`objective_scope`](#objective_scope) |
| `consensus_rule` | No | `"majority"` (default), `"plurality"`, `"plurality_median"` or `"precomputed"`. `precomputed` (base `ordm` only - any other base fails the QL item): the **transformer** supplies the consensus of each (job, label) in the eval column `auditor_response` and `fact_ordm.sql` uses it as-is (a (job, label) with no value has no consensus); for consensus rules the SQL cannot express, e.g. one computed over every week of the project when `fact_ordm` only sees one reporting week (Melody, 2026-11). Consensus rule of the multi-review fact derivation, read at QL time by `ql_sync` (not frozen into eval). `majority` = strict >50% of the responses; `plurality` = the most frequent response, **only if unique** (a tie for first place leaves that label without consensus, `labels_total = 0`). `plurality_median` = plurality, but a tie for first place is broken by picking the tied response **closest to the median of all the job's responses** (lowest value on equal distance); it needs a numeric label (the ordinal codes) - a non-numeric label such as Yes/No keeps the tie unresolved (no consensus). Honoured by `fact_ordm.sql` only (bases `halo`/`audit`/`multi` ignore it). Any other value fails the QL item. Used by Melody (FOB-571) |
| `agreement_unit` | No | `"label"` (default) or `"job"`. Base `ordm` only (any other base fails the QL item). `job`: a (job, rater) counts as **one** agreement only when **every** label of the job agrees with its consensus (within tolerance); one disagreeing label makes the whole job a disagreement. A job where any of the rater's labels has no consensus is **not scorable** (`jobs_total = 0`, still counted in `jobs_distinct`). `score`/`accuracy` become `jobs_correct/jobs_total` at levels 2–6 and `stream`; the label ladder (`ql-*-label`) is unaffected (always label-based). Implemented by `fact_ordm.sql` (`job_override_score`) + `fact_job.sql`. Not mirrored in the PREAGGREGATED engine. Used by Melody (FOB-571) |
| `market_signal` | No | `{"column": "<raw column>", "mode": "disambiguate" \| "source", "aliases": {...}}` — a per-row market read from a raw column, for the **Falcon** market resolution (production since the Mercury cutover, 2026-11-16). See [`market_signal`](#market_signal) |
| `objective_targets` | No | `{"<MARKET>": <target>, "*": <target>}` — quality targets for the project objectives that have **no** Quality target in Mercury (Mercury always wins). Keys are markets (case-insensitive), `"*"` covers every other objective; values on the 0–100 or 0–1 scale. Read at QL time, never frozen. See [`objective_targets`](#objective_targets) |

---

## `files_filter`

Controls which files inside a week folder are considered valid raw data for the project.

```json
"files_filter": {
  "begins_with": "myproject_",
  "contains": ["_audit_"],
  "ends_with": ".csv"
}
```

| Key | Required | Type | Description |
|---|---|---|---|
| `begins_with` | No | string | Filename must start with this literal string |
| `contains` | No | string or array of strings | Filename must contain all listed substrings (in order) |
| `ends_with` | No | string or list of strings | Filename must end with this literal string; a list means "any of them" (e.g. `[".csv", ".xlsx"]` when a source switches export format - Murray, 2026-11) |
| `match_case_insensitive` | No | boolean | When `true`, `begins_with`/`contains`/`ends_with` are all matched case-insensitively. Default `false` (unchanged case-sensitive behaviour). |

The three parts are combined into a single regex: `^<begins_with>.*<contains[0]>.*<contains[1]>...*<ends_with>$`. Matching is case-sensitive unless `match_case_insensitive` is `true`.

**Examples:**

```json
{ "begins_with": "HALO_", "ends_with": ".csv" }
```
→ matches `HALO_week42.csv`, rejects `halo_week42.csv` or `HALO_week42.xlsx`

```json
{ "begins_with": "audit_", "contains": ["_en-us_"], "ends_with": ".xlsx" }
```
→ matches `audit_2025_en-us_w01.xlsx`

```json
{ "contains": ["OLD"], "match_case_insensitive": true }
```
→ matches both `Weekly_Old.csv` and `Weekly_OLD.csv`

If all three matching keys (`begins_with`/`contains`/`ends_with`) are omitted or empty, the filter matches every file in the folder (`.*`).

---

## `min_instances_per_job`

Optional, top-level (next to `files_filter`, not inside `module_config`), integer ≥ 1. When set to N ≥ 2,
every job whose transformer output carries fewer than N **distinct `rater_id`s** is dropped entirely —
all of its rows, for all raters and labels. `1` is accepted as an explicit no-op; omit the key for the
same effect.

```json
{
  "files_filter": { ... },
  "dataset_type": "UQD",
  "module": "UQD",
  "min_instances_per_job": 2,
  "module_config": { ... }
}
```

**Why it exists.** Multireview sources can export stray instances of old jobs long after their
week-ending: the week's file then contains a job with a single rating instance whose sibling instance
lives in a much older export. A lone instance can never form a consensus, so it already scores zero at
QL time (`fact_multi.sql` requires ≥ 2 agreeing or ≥ 3 responses) — but it still inflates
`jobs_distinct`, `raters_distinct` and the other volume counters, and shows raters with non-scorable
work. This key removes those jobs at transform time, visibly, instead of requiring the data provider
to hand-filter the raw export.

**Semantics and behaviour:**

- Instance = a distinct `rater_id` on the job, counted on the transformer's long output (one job×rater
  pair counts once regardless of how many label rows it produced).
- Module-agnostic: applied by `transform_rawdata.process_file()` **after** the dispatcher and **after**
  the weekly rater exclusion — deliberately, so a job left below the threshold *because* its other
  instance came from an excluded trainee is dropped too. It never applies to `PREAGGREGATED` projects
  (they bypass `process_file` entirely).
- Dropped rows are counted as `skipped_below_min_instances` in the ingestion report's attrition funnel,
  with `jobs_below_min_instances` (distinct jobs) and the threshold echoed alongside; the counter is
  recorded (possibly 0) whenever the filter is active, so the report states it ran.
- An invalid value (non-integer, boolean, < 1) **fails the item** with
  `transform_error = invalid_min_instances_per_job` — a requested filter that silently didn't run would
  put the unwanted jobs back in. A transformer output missing `job_id`/`rater_id` fails with
  `min_instances_columns_missing`; a file where *every* job is below the threshold fails with
  `all_jobs_below_min_instances`.
- Note the residual gap: a stale instance that lands in the **same** weekly export as a fresh one makes
  the job pass the threshold and form a consensus. If that becomes a real problem, the right
  discriminant is the job/rating date, not the instance count — this key does not cover it.

---

## `objective_scope`

> **Obsolete since the Mercury cutover (2026-11-16)**: markets are resolved on the Falcon roster, which
> identifies a segment by its own staffing group (`falcon_project_map.csv`); the key is ignored with a
> warning. Kept below for the historical parquet it shaped.

Optional, top-level (next to `files_filter`, not inside `module_config`). Narrows the candidate project
objectives of the objective resolver to the ones this pipeline segment can belong to.

```json
{
  "files_filter": { "contains": ["SRT_QA_Review_"] },
  "dataset_type": "ANY",
  "module": "ADHOC",
  "objective_scope": { "name_contains": ["(VSR MOS)"] },
  "module_config": { "tolerance": 1 }
}
```

| Key | Type | Meaning |
|---|---|---|
| `name_contains` | string or array of strings | The objective name must contain **at least one** of them |
| `name_excludes` | string or array of strings | The objective name must contain **none** of them |

Both keys are optional and combine with AND. Matching is a case-insensitive substring match on
`project_objective_name`.

**Why it exists.** Some Mercury projects host a separate workflow that the pipeline reports as its own
segment, and its raters' CTAs are assigned to both the main objective and the workflow-specific
objective of the same market, with the same status. Waxmallow VSR MOS (`a01TR000011RENbYAO-2`,
FOB-628) is the case: its US raters sit on both "English-United States" and
"English-United States(VSR MOS)", both Hidden. Nothing in the data can tell them apart. Only the
segment the file arrived in can. Without the scope those rows resolve `unmapped_ambiguous`.

**Semantics and behaviour:**

- It is a **filter**, not a tie-break. Out-of-scope objectives are removed from every candidate set the
  resolver uses: the registry, the rater assignments and the queue map. They are never chosen, even
  when they are the rater's only assignment.
- A rater whose assignments are all out of scope is treated like a rater with no assignment. The queue
  and single-objective rules are tried next. If nothing resolves, the row lands on the
  `unmapped_out_of_scope` rule.
- Applied at transform time (`transform_rawdata.apply_objective_mapping`) and frozen into eval like any
  other resolution. Changing the scope affects only newly transformed weeks; older weeks need a
  re-transform.
- An invalid value fails the item. This covers a non-object, an unknown key, an empty list or a
  non-string entry. It also covers a scope that matches **none** of the project's objectives (typo,
  renamed objectives), because every row would otherwise go UNMAPPED silently.
- Not read by the PREAGGREGATED engine or by the reshape modules that call the resolver directly
  (Stonecoal V4, Churchill). They keep the unscoped behaviour.

---

## `market_signal`

**Production since the Mercury cutover (2026-11-16).** A per-row market taken from a raw-data column,
used by the Falcon contributor → market resolution (`pipeline_lib/lookups/market_resolution.py`) next to the
Falcon roster (`combined_rosters`, the source of truth) and the queue. Implemented in
`pipeline_lib/market_signal.py`.

```json
"market_signal": {"column": "source.market", "mode": "source", "aliases": {"XX-YY": "LL-CC"}}
```

| Field | Required | Description |
|---|---|---|
| `column` | Yes | Raw column holding the market of each row |
| `mode` | No | `"disambiguate"` (default) or `"source"`, see below |
| `aliases` | No | Explicit `value → market` rewrites, applied before normalisation |

**Modes.**

- `disambiguate`: the roster stays the source of truth. The signal is used **only** when the
  rater's roster rows carry several markets (rule `contributor_signal`) or the rater is not on
  the roster (`signal`). It is tried **before** the queue, because it is a per-row market while a
  queue maps to a set of markets. A signal that contradicts a single-market roster is flagged
  (`contributor_signal_mismatch`) and never applied.
- `source`: the signal is the market whenever it normalises to a known market (`contributor` when
  it equals the rater's only roster market, `contributor_signal` when it is one of several,
  `signal_override` when the roster says otherwise, `signal` when the rater is not on the roster).
  A blank or unrecognised value falls back to the roster/queue waterfall. Meant for projects whose
  roster is known to be incomplete.

**Normalisation.** Upper-case, `_` → `-`, aliases, then: a value in the known market vocabulary
(every market of the Falcon roster and of the max-bill/`markets_db` join) is kept; a reversed
country-language code (`PH-TL`) is flipped when the flipped code is known; anything else counts
as **no signal**. Values are never guessed.

**Mechanics.** `dispatcher.process_dataframe()` copies the declared column into a stable
`market_signal` column **before** the transformer runs, so a module only needs to keep that
column in its output (ADHOC modules list it in their kept columns; Uolo does). A declared column
missing from the raw file raises `ValueError` (the item fails, no silent fallback). The raw value is
frozen into the eval column `market_signal`, the deciding rule into `market_rule`;
`market_overridden` is TRUE when the market came from the signal (`signal`, `signal_override`).
`utils/falcon_staging_compare.py` rebuilds the keys of a `market_signal` project from its raw files
by running the real transformer in memory (`--market-signal PID=JSON` overrides the DSL for a
staging run).

**Uolo (2026-11).** `{"column": "source.market", "mode": "source"}`. The Uolo roster keeps one row
per contributor although contributors hold CPs in several markets (ES-MX/ES-CO, TL-PH/EN-PH), so
the raw `source.market` is the truth for now. Switch to `"disambiguate"` once the roster has one row
per CP: a DSL change, no code change. Edit DSL keys with `utils/masterfile_set_dsl_key.py`
(dry-run by default, `--apply` writes via Excel COM after a backup copy).

---

## `objective_targets`

> **Since the Mercury cutover (2026-11-16) targets are per MARKET** (the objective grain is keyed by
> market). Precedence: Falcon quality targets (`raw_prd.srt_ops.publish__target_export` since 2026-11-25,
> formerly `falcon_targets`; valid for the reporting week) → this key (explicit market, then
> `"*"`) → the frozen Mercury backup (`mercury_market_targets_frozen.csv`). Implemented by
> `market_resolution.lookup_market_targets` / `target_map_df`. The text below predates the cutover
> where it talks about Mercury objectives.

Optional, top-level (next to `files_filter`, not inside `module_config`). A fallback for the per-objective
quality **target** used by the QL target panel (`project_objective_target`, `is_above_target`,
`raters_above_target`, `pct_raters_above_target`), for projects whose objectives have no target of type
**Quality** in Mercury (2026-11, FOB-668: Amaranth had ADT/Units/Headcount targets but no Quality one).

```json
{
  "files_filter": { ... },
  "dataset_type": "HALO",
  "module": "HALO",
  "objective_targets": {"EN-US": 90, "EN-PH": 90},
  "module_config": { ... }
}
```

| Key | Meaning |
|---|---|
| a market, e.g. `"EN-US"` | Target for every objective of the project whose market (cache table B, `objective → market`) is this one. Case-insensitive. Two objectives sharing a market both get it |
| `"*"` | Target for every other objective of the project, including objectives with no market in the cache |

Values are numbers on the 0–100 or the 0–1 scale (`90` and `0.9` are the same target; the same
normalisation Mercury's own targets get: a value > 1 is a percentage, so `1` means 100%).

**Semantics and behaviour:**

- **Mercury always wins.** The fallback only fills objectives with no cached Mercury Quality target;
  an objective that has one is never touched, so a target added to Mercury later takes over by itself
  at the next `--cache-sync` — the DSL entry can then be removed, but leaving it is harmless.
- Resolved at **QL time** (`objective_cache.target_map_df` for the SQL path,
  `objective_cache.lookup_objective_targets` for the PREAGGREGATED modules that build their own target
  panel — Teapot, Churchill, Stonecoal), never frozen into eval: adding or changing it affects the QL
  tables computed from then on. Already-synced weeks need `TransformationQueueManager.reset_ql_sync`
  (SQL path) or a re-transform (PREAGGREGATED) to pick it up.
- Per segment: each segment's own value drives its levels 1–5 and `ql-stream`. `ql-project` (the
  cross-segment union) uses the union of every same-base segment's `objective_targets`; on a market
  given different values by two segments the segment whose item is running wins, with a warning — keep
  the segments aligned.
- A market that matches no objective of the project is ignored with a warning (typo, or the cache
  doesn't know the objective yet). The objectives the fallback filled are logged (`objective_targets
  fallback for ...`).
- An invalid value (non-object, empty key, non-numeric/boolean value, value ≤ 0 or > 100, two keys that
  differ only by case) **fails the item**: a target the config asks for but can't apply would silently
  blank the target panel.

---

## `dataset_type`

Declares the expected column layout of the raw files. The pipeline validates this at snapshot time by reading the file header and checking for the required columns listed in `config.DATASET_HEADER`.

| Value | Required header columns |
|---|---|
| `"HALO"` | `SRT Annotator ID`, `Vendor Auditor ID`, `SRT Job ID`, `Time (PT)`, `Vendor Tag` |
| `"GALA"` | `annotator_id`, `auditor_id`, `task_id`, `task_name`, `audit_status`, `rubric_answer`, `QA_score`, `original_submission_time` |
| `"ADAP"` | `_unit_id`, `_created_at`, `_worker_id`, `_tainted`, `_channel` |
| `"UQD"` | `actor_id`, `quality_actor_id`, `job_id`, `review_ds`, `queue_name`, `decision_data`, `quality_decision_data`, `extracted_label` |
| `"CVS"` | `sample_ds`, `entity_id`, `rater_id`, `routing_name`, `rater_decision_data`, `auditor_decision_data`, `confusion_type`, `config` |
| `"UQD-LIKE"` | `actor_id`, `decision_data`, `decision_id`, `job_final_derived_state`, `job_id`, `last_review_ds`, `queue_name` |
| `"HALO-LIKE"` | `Annotator ID`, `Annotation Date And Time`, `Annotation Job ID`, `Annotation AHT s`, `Audit Date And Time`, `Is Job Successful?` |
| `"MULTI-UNPIVOTED"` | `job_id`, `reviewer_id`, `question`, `answer` |

A file that matches the filename filter but fails the dataset type check is flagged as `invalid:<TYPE>` in the snapshot and never enqueued.

---

## `module`

Selects which Python transformer module processes this project's data.

| Value | Module file | Description |
|---|---|---|
| `"HALO"` | `mod_halo.py` | Rubric-based audit data from the HALO admin tool |
| `"GENERIC"` | `mod_generic.py` | Flexible handler for audit, multi-review, and outcome methodologies |
| `"UQD"` | `mod_uqd.py` | UQD platform exports |
| `"CVS"` | `mod_cvs.py` | Comparative Vote Survey exports |
| `"GALA"` | `mod_gala.py` | GALA rubric audit exports |
| `"ADHOC"` | `mod_<pipeline_project_id>_<Codename>.py` | Per-project custom transformer (dynamically loaded) |
| `"PREAGGREGATED"` | `project_transformers/mod_<pipeline_project_id>_<Codename>.py` | Per-project reshape of externally pre-aggregated metrics (no granular data, bypasses eval entirely). Legacy DSL value `"AGGREGATE"` is still accepted and canonicalised to this at dispatch time. |

For `"ADHOC"`, the pipeline imports the project's module file (`mod_<pipeline_project_id>_<Codename>.py`) at runtime, where `<pipeline_project_id>` is the project's **Pipeline Project ID** (the Mercury Project ID plus the segment, e.g. `a01Hs00001ocUa3IAE-0`) taken from the project registry row, and `<Codename>` is the project codename. For `"PREAGGREGATED"`, see the dedicated section below — it imports from the **same** `project_transformers/` package (there is no separate `aggregate_transformers/` package) but follows a different, per-level contract (`generate_report`, not `transform`).

---

## `module_config`

The body of `module_config` depends on the selected `module`. All modules share a common set of **pre-processing directives** that run before the module-specific logic. Module-specific keys are described in the sections that follow.

The transform stage also injects two keys at run time (never set them in the masterfile): `reporting_week` (the week folder's Friday, `YYYY-MM-DD`) and `raw_file_path` (the full path of the raw file being transformed — the dispatcher's dataframe is only the first sheet of a workbook, so a module that needs another sheet or sibling files in earlier week folders re-reads from here).

---

### Pre-processing Directives (all modules)

These keys are evaluated in order — rename first, then string replace, then regex replace — before the dataframe is handed to the transformation function.

#### `rename_columns`

Renames columns before any other processing. Useful when a data source changes column names without changing the data structure.

```json
"rename_columns": [
  { "from": "Annotator ID",  "to": "SRT Annotator ID" },
  { "from": "Old Column",    "to": "New Column" }
]
```

| Key | Required | Description |
|---|---|---|
| `from` | Yes | Exact current column name |
| `to` | Yes | Replacement name |

If the `from` column does not exist in the dataframe, the entry is silently skipped.

#### `replace_strings`

Performs a literal (non-regex) find-and-replace on the string values of specified columns.

```json
"replace_strings": [
  {
    "find": "Approved ",
    "replace": "Approved",
    "columns": ["vendor_tag", "Status"]
  },
  {
    "find": "N/A",
    "replace": "",
    "columns": ["Notes"]
  }
]
```

| Key | Required | Description |
|---|---|---|
| `find` | Yes | Literal string to search for |
| `replace` | Yes (default `""`) | Replacement string |
| `columns` | Yes | List of column names to apply the replacement to |

Columns not present in the dataframe are skipped.

#### `replace_regex`

Performs a regex-based find-and-replace on specified columns.

```json
"replace_regex": [
  {
    "pattern": "^\\d{4}-\\d{2}-\\d{2}T",
    "replace": "",
    "columns": ["submission_date"]
  }
]
```

| Key | Required | Description |
|---|---|---|
| `pattern` | Yes | Python regex pattern string (remember to double-escape backslashes in JSON) |
| `replace` | Yes (default `""`) | Replacement string |
| `columns` | Yes | List of column names |

#### `workflow_map`

Declares a **roster CSV file** expected in the same week folder as the raw data. The pipeline loads it and builds a dictionary of `rater_id → market_code`.

After transformation, each row's `workflow` column is replaced with the market code from this map. Rows whose rater ID is not in the roster are dropped.

```json
"workflow_map": "roster.csv"
```

The roster file is auto-detected by column name heuristics:
- The market column must contain strings matching `XX-XX` (e.g. `EN-US`); the column name must include the word "market".
- The ID column must contain digit-only strings of 10+ characters; the column name must include `srt`, `id`, `contributor`, or `rater`.

Leading `#` and `'` characters in the ID column are stripped automatically.

#### `email_srt_map`

Declares an **email-to-SRT-ID CSV file** expected in the same week folder. The pipeline maps the raw `Email` column to a numeric `srtid` before transformation. Rows with no match are dropped.

```json
"email_srt_map": "email_map.csv"
```

The file must contain one column of email addresses and one column of SRT IDs (10+ digits). Column names are detected heuristically.

The raw email column defaults to `Email`; set `email_srt_map_column` to use another one (e.g. `"latest.workerEmail"` for ADAP job reports). Emails are matched case-insensitively and trimmed on both sides. A declared column missing from the raw data fails the item; a declared map file missing from the week folder logs a warning and leaves `srtid` unset.

---

### `info_columns`

Shared by the HALO and GENERIC modules. Maps the actual column names in the raw file to the standardised internal names used by the transformer.

```json
"info_columns": {
  "rater_id_column":        "SRT Annotator ID",
  "auditor_id_column":      "Vendor Auditor ID",
  "job_id_column":          "SRT Job ID",
  "submission_date_column": "Time (PT)",
  "vendor_tag_column":      "Vendor Tag",
  "workflow_column":        "Queue Name",
  "manual_score_column":    "Vendor Manual QA Score"
}
```

Which keys are recognised depends on the module (see module-specific sections). If a key is omitted, the module tries a list of built-in fallback column names. If no fallback matches, the row is either skipped or a default value is synthesised.

---

## Module: HALO

```json
{
  "files_filter":   { ... },
  "dataset_type":   "HALO",
  "module":         "HALO",
  "module_config":  {
    "info_columns": {
      "rater_id_column":        "SRT Annotator ID",
      "auditor_id_column":      "Vendor Auditor ID",
      "job_id_column":          "SRT Job ID",
      "submission_date_column": "Time (PT)",
      "vendor_tag_column":      "Vendor Tag",
      "workflow_column":        "Queue Name",
      "manual_score_column":    "Vendor Manual QA Score"
    },
    "rubric": [
      {
        "rubric_extended": "Mentions the Advertiser",
        "rubric_name":     "mentions_advertiser",
        "rubric_penalty":  25
      }
    ],
    "rename_columns": [ ... ],
    "replace_strings": [ ... ]
  }
}
```

### `info_columns` (HALO)

| Key | Default fallback column | Required |
|---|---|---|
| `rater_id_column` | `SRT Annotator ID` | Yes |
| `auditor_id_column` | `Vendor Auditor ID` | Yes |
| `job_id_column` | `SRT Job ID` | Yes |
| `submission_date_column` | `Time (PT)` | Yes |
| `vendor_tag_column` | `Vendor Tag` | Yes |
| `workflow_column` | `Rubric Name`, then `Queue Name` | No (defaults to `"default_workflow"`) |
| `manual_score_column` | `Vendor Manual QA Score` | No (defaults to `pd.NA`) |

### `rubric`

An optional array of rubric entry declarations. Each entry names a rubric column in the raw file and assigns a penalty.

```json
"rubric": [
  {
    "rubric_extended": "Mentions the Advertiser",
    "rubric_name":     "mentions_advertiser",
    "rubric_penalty":  25
  },
  {
    "rubric_extended": "Incorrect Category",
    "rubric_name":     "incorrect_category",
    "rubric_penalty":  "50%"
  }
]
```

| Key | Required | Description |
|---|---|---|
| `rubric_extended` | Yes | Exact column name in the raw file |
| `rubric_name` | Yes | Slug used in the output (alphanumeric + underscores). Must be unique within the rubric: a duplicate is suffixed `_2`, `_3`, ... with a warning, never merged. |
| `rubric_penalty` | Yes | Numeric penalty per occurrence. Can be an integer (`25`), a decimal (`0.25`), or a percentage string (`"25%"`). Values ≥ 1 are treated as percentages and divided by 100 automatically. |

**Auto-generation.** If `rubric` is empty or omitted, the transformer auto-generates the rubric by analysing rows where only a single rubric column is non-zero and back-computing the penalty as `deduction ÷ factor`. It then propagates through multi-column rows iteratively. Explicitly declared entries take priority and are never overwritten by auto-detection; auto-detection still runs for any raw rubric column not declared. (Until 2026-09 the generator only read the legacy keys `rubric_entry`/`rubric_column`, so declared entries were silently ignored and the heuristic always ran - fixed; both spellings are accepted now.)

**Job correctness.** A job is `job_correct = True` if `vendor_tag == "Approved"`. Jobs with an empty vendor tag are considered unaudited and are excluded entirely.

**Output schema per row:**

| Column | Description |
|---|---|
| `workflow` | Queue or market code |
| `job_date` | Normalised ISO date |
| `rater_id` | Contributor ID |
| `auditor_id` | Auditor ID |
| `job_id` | Task/job identifier |
| `job_correct` | True if vendor tag is "Approved" |
| `job_manual_score` | Manual QA score ÷ 100 (0–1) |
| `rubric` | Rubric entry slug |
| `factor` | Raw rubric factor value (integer, typically 0 or 1) |
| `rubric_penalty` | Penalty fraction for this rubric entry |
| `rubric_score` | `factor × (−penalty)` |

---

## Module: GENERIC

The GENERIC module handles four distinct methodologies, all selected via the `quality_methodology` key.

### Methodology: `"audit"` (pivoted)

Compares rater answers against auditor answers across a set of label columns. Each label has a rater column and an auditor column. The transformer computes `is_correct` (and a `confusion_type`) for each label.

```json
{
  "files_filter":  { ... },
  "dataset_type":  "HALO-LIKE",
  "module":        "GENERIC",
  "module_config": {
    "info_columns": {
      "rater_id_column":   "Annotator ID",
      "auditor_id_column": "Auditor ID",
      "job_id_column":     "Annotation Job ID",
      "job_date_column":   "Annotation Date And Time",
      "workflow_column":   "Queue Name"
    },
    "quality_methodology": "audit",
    "labels": [
      {
        "label_name":          "url_classification",
        "rater_label_column":  "Annotation URL Classification",
        "auditor_label_column":"Audit URL Classification",
        "auditor_column_type": "answer",
        "weight":              1.0
      },
      {
        "label_name":          "url_classification_ok",
        "auditor_label_column":"KPI: Is URL classified correctly?",
        "auditor_column_type": "agreement",
        "weight":              0
      },
      {
        "label_name":          "title_incorrect",
        "auditor_label_column":"KPI: Is Title annotated incorrectly?",
        "auditor_column_type": "disagreement"
      }
    ]
  }
}
```

#### `info_columns` (GENERIC)

| Key | Required | Description |
|---|---|---|
| `rater_id_column` | Yes | Column containing the rater/contributor ID |
| `auditor_id_column` | Yes (audit/outcome) | Column containing the auditor ID |
| `job_id_column` | Yes | Column containing the task/job ID |
| `job_date_column` | No | Job submission date column. If omitted, the reporting week date is used for all rows. |
| `workflow_column` | No | Workflow/queue column. If omitted, all rows get `"default_workflow"`. |

#### `labels` (audit)

An array of label definitions. The order determines the column order in the output.

| Key | Required | Type | Description |
|---|---|---|---|
| `label_name` | Yes | string | Internal label identifier, used in the output `parent_label` column |
| `rater_label_column` | Conditional | string | Column with the rater's answer. Required when `auditor_column_type = "answer"`. Omit for `"agreement"` or `"disagreement"` types. |
| `auditor_label_column` | Yes | string | Column with the auditor's answer or verdict |
| `auditor_column_type` | Yes | string | How to interpret the auditor column — see below |
| `weight` | No | number | Contribution weight for this label in score calculations (default `1.0`) |

**`auditor_column_type` values:**

| Value | Behaviour |
|---|---|
| `"answer"` | Auditor column contains the correct answer for the label. `is_correct` = rater answer matches auditor answer (exact string match after strip). |
| `"agreement"` | Auditor column is a boolean flag (`true`/`1`/`yes`/`agree`/…). When the auditor flags agreement (`True`), the rater's response is considered correct. |
| `"disagreement"` | Inverse of `"agreement"`. When the auditor flags disagreement (`True`), the rater's response is considered **incorrect**. |

For `"agreement"` and `"disagreement"` types, `rater_label_column` is automatically synthesised from the auditor column value rather than read from a raw column.

**Truthiness tokens recognised by `"agreement"` / `"disagreement"`:**
- True: `"1"`, `"true"`, `"yes"`, `"y"`, `"t"`, `"agree"`, `"correct"`
- False: `"0"`, `"false"`, `"no"`, `"n"`, `"f"`, `"disagree"`, `"incorrect"`
- Non-zero numerics are also treated as True.

**Output schema per row:** `workflow`, `job_date`, `rater_id`, `auditor_id`, `job_id`, `parent_label`, `rater_response`, `auditor_response`, `is_correct`, `is_label_binary`, `confusion_type`, `weight`

---

### Methodology: `"multi"`, `data_structure: "pivoted"`

No auditor — only rater responses across multiple label columns. Used for multi-annotator datasets where agreement is measured statistically rather than against an auditor.

```json
{
  "files_filter":  { ... },
  "dataset_type":  "ADAP",
  "module":        "GENERIC",
  "module_config": {
    "info_columns": {
      "rater_id_column": "actor_id",
      "job_id_column":   "entity_id",
      "job_date_column": "job_date"
    },
    "quality_methodology": "multi",
    "data_structure":      "pivoted",
    "labels": [
      {
        "label_name":         "url_classification",
        "rater_label_column": "Annotation URL Classification",
        "weight":             1.0
      },
      {
        "label_name":         "url_ok",
        "rater_label_column": "Annotation URL OK",
        "weight":             0
      }
    ]
  }
}
```

#### `labels` (multi / pivoted)

| Key | Required | Description |
|---|---|---|
| `label_name` | Yes | Internal label identifier |
| `rater_label_column` | Yes | Column with the rater's answer |
| `weight` | No | Label weight (default `1.0`) |

The transformer unpivots the label columns to long format. Each output row represents one (job, rater, label) triple.

**Output schema per row:** `workflow`, `job_date`, `rater_id`, `job_id`, `parent_label`, `rater_response`, `weight`

---

### Methodology: `"multi"`, `data_structure: "unpivoted"`

For datasets already in long format, where each row contains a question/label name and the rater's answer.

```json
{
  "files_filter":  { ... },
  "dataset_type":  "MULTI-UNPIVOTED",
  "module":        "GENERIC",
  "module_config": {
    "info_columns": {
      "rater_id_column": "reviewer_id",
      "job_id_column":   "job_id",
      "job_date_column": "review_date"
    },
    "quality_methodology":   "multi",
    "data_structure":        "unpivoted",
    "label_column":          "question",
    "rater_response_column": "answer",
    "excluded_labels": ["metadata", "internal_comment"],
    "label_weights": {
      "fluency":    1.0,
      "adequacy":   1.0,
      "style":      0.5,
      "formatting": 0.0
    }
  }
}
```

| Key | Required | Description |
|---|---|---|
| `label_column` | Yes | Column whose values are the label/question names |
| `rater_response_column` | Yes | Column whose values are the rater's answers |
| `excluded_labels` | No | Array of label values to drop before processing |
| `label_weights` | No | Dictionary mapping label names to weights. Labels not listed default to weight `1.0`. |

**Output schema per row:** `workflow`, `job_date`, `rater_id`, `job_id`, `parent_label`, `rater_response`, `weight`

---

### Methodology: `"outcome"`

A simplified pass/fail assessment where the raw data contains a single outcome column per job rather than granular label comparisons. Suitable for HALO-like data sources that are not in the native HALO format.

```json
{
  "files_filter":  { ... },
  "dataset_type":  "HALO-LIKE",
  "module":        "GENERIC",
  "module_config": {
    "info_columns": {
      "rater_id_column":   "Annotator ID",
      "auditor_id_column": "Auditor ID",
      "job_id_column":     "Annotation Job ID",
      "job_date_column":   "Annotation Date And Time"
    },
    "quality_methodology":           "outcome",
    "outcome_column":                "Is Job Successful?",
    "discard_if_empty":              true,
    "positive_outcome":              "TRUE",
    "positive_outcome_case_sensitive": false
  }
}
```

| Key | Required | Default | Description |
|---|---|---|---|
| `outcome_column` | Yes | — | Column name containing the pass/fail verdict |
| `discard_if_empty` | No | `true` | If `true`, rows where `outcome_column` is blank are dropped |
| `positive_outcome` | No | `true` | The value in `outcome_column` that means "job is correct" |
| `positive_outcome_case_sensitive` | No | `false` | Whether the comparison is case-sensitive |

**Output schema per row:** `workflow`, `job_date`, `rater_id`, `auditor_id`, `job_id`, `job_correct`, `job_manual_score`, `rubric`, `factor`, `rubric_penalty`, `rubric_score`

The output uses HALO's schema (with a synthetic `default_rubric` entry) so it is processed by the same downstream path as HALO data (`fact_halo.sql` at QL time).

---

## Module: UQD

Processes exports from the UQD platform. The `module_config` structure is specific to this module; consult `mod_uqd.py` for the full list of accepted keys. The `dataset_type` must be `"UQD"` or `"UQD-LIKE"`.

```json
{
  "files_filter":  { "begins_with": "uqd_", "ends_with": ".csv" },
  "dataset_type":  "UQD",
  "module":        "UQD",
  "module_config": {
    "exclude_if": [
      { "column": "quality_methodology", "values": ["Quality Rubric"] }
    ]
  }
}
```

`module_config.exclude_if` optionally removes raw rows whose configured column exactly
matches any listed value. Matching ignores surrounding whitespace and letter case. The
transform report records the number removed as `discarded_exclude_if`; a rule naming a
column absent from the input has no effect.

---

## Module: CVS

Processes Comparative Vote Survey exports. The `dataset_type` must be `"CVS"`.

```json
{
  "files_filter":  { "begins_with": "cvs_", "ends_with": ".csv" },
  "dataset_type":  "CVS",
  "module":        "CVS",
  "module_config": { }
}
```

---

## Module: GALA

Processes GALA rubric audit exports. The `dataset_type` must be `"GALA"`.

```json
{
  "files_filter":  { "ends_with": ".csv" },
  "dataset_type":  "GALA",
  "module":        "GALA",
  "module_config": { }
}
```

---

## Module: SPOTCHECK — REMOVED (2026-08)

The SPOTCHECK module was removed from the pipeline (no project, active or deprecated, used it —
census of 2026-07-09). `mod_spotcheck.py`, the dispatcher entry and the `"SPOTCHECK"`
`DATASET_HEADER` shape are gone; the code is recoverable from git history. The `spotcheck_data`
Excel sheet fallback in `load_df_from_filepath()` remains (it is generic load behaviour).

---

## Module: ADHOC

Used when a project needs fully custom transformation logic that cannot be expressed in the standard DSL. The transformer is loaded at runtime from a file named `mod_<pipeline_project_id>_<Codename>.py` (Pipeline Project ID plus codename) in `pipeline_lib/project_transformers/`.

```json
{
  "files_filter":  { ... },
  "dataset_type":  "HALO",
  "module":        "ADHOC",
  "module_config": { }
}
```

The custom file must expose a `transform(df, project_metadata)` function with the same signature as all other modules:

```python
def transform(df: pd.DataFrame, project_metadata: dict) -> tuple[pd.DataFrame, dict]:
    stats = {}
    # ... custom logic ...
    return df_transformed, stats
```

---

## Module: PREAGGREGATED

Used for projects that receive **no granular data** — only metrics already pre-aggregated externally (e.g. accuracy/F1 computed per rater per day, or per workflow per day) — and therefore can never produce eval rows. Unlike every other module, `PREAGGREGATED` projects skip the eval table / Parquet / DuckDB entirely: the transform stage (`preaggregated_engine.py`, formerly `aggregate_engine.py`) hands each declared level straight to the project's reshape module, and every level it produces — declared or cascaded — becomes a real QL table. The legacy DSL value `"AGGREGATE"` is still accepted and canonicalised to `"PREAGGREGATED"` in `transform_rawdata.process_item()` before dispatch, so existing masterfile rows (e.g. Teapot) don't need to change to keep working.

`files_filter`/`dataset_type` are still populated normally — they're what `rawdata_fetch.py` uses to detect new/changed source files and enqueue them, exactly like any other project. If the source files' header happens to match one of the existing `DATASET_HEADER` shapes (`config.py`), reuse that `dataset_type`. Otherwise use the reserved sentinel `"ANY"`, which skips the header check entirely (`pipeline_utils.check_dataset_type` short-circuits to `True`) — appropriate for externally pre-aggregated files whose columns don't resemble any of the standard platform exports.

```json
{
  "files_filter":  { "contains": ["structured_description", "last_7_days"], "ends_with": ".csv" },
  "dataset_type":  "ANY",
  "module":        "PREAGGREGATED",
  "module_config": {
    "source_grains": {
      "contributor":       { "file_pattern": "annotation_structured_description_rater_stats_last_7_days_2*.csv", "file_select": "week_ending" },
      "contributor_label": { "file_pattern": "annotation_structured_description_rater_stats_last_7_days_2*.csv", "file_select": "week_ending" },
      "project":           { "file_pattern": "annotation_structured_description_rater_stats_last_7_days_2*.csv", "file_select": "week_ending" },
      "project_label":     { "file_pattern": "annotation_structured_description_rater_stats_last_7_days_2*.csv", "file_select": "week_ending" }
    }
  }
}
```
(This is the shape of the real Churchill Structured Description project —
`mod_a01Hs00001q1a2WIAQ-0_ChurchillStructured.py` — every grain read from the single latest rolling
7-day audit file: per-rater rows for `contributor`/`contributor_label`, the file's `all` row verbatim
for `project`/`project_label`. Objective/workflow are cascaded by the engine; the real row also
declares `"project_measures_verbatim": ["objective", "workflow", "objective_label", "workflow_label"]`
inside `module_config`, which then copies the declared project figures onto them — see the key in the
table below. See that module for the worked implementation.)

| Key | Required | Description |
|---|---|---|
| `source_grains` | Yes | Dict keyed by **QL level name** (`label`, `job`, `contributor`, `objective`, `workflow`, `project` — i.e. `cfg.QL_LEVELS`; no other key is valid). Declare **only** the finest/coarsest grain(s) this project's source data actually supports — the rest of the ladder is derived by cascade (see below). The legacy key name `aggregation_levels` (same shape) is still read as a fallback when `source_grains` is absent — this is how existing rows (Teapot) keep working unrenamed. |
| `source_grains.<level>.file_pattern` | Yes | A glob pattern (`*` wildcard, matched with `glob.glob`) evaluated against the project's weekly raw folder (`WE yyyy.mm.dd`). Every file currently present that matches the pattern is loaded and concatenated — there is no date parsing and no "all files must be present" check. Multiple levels may share the same `file_pattern`; the matching files are then loaded once and reused across those levels. |
| `project_measures_verbatim` | No | List of levels among `objective`, `workflow`, `objective_label`, `workflow_label` (2026-11-18; before, a `PROJECT_MEASURES_VERBATIM` module attribute, now ignored with a warning). After the cascade, the **measures** of those levels (counters + metric panel; label levels matched by label, `jobs_*` kept NULL) are replaced by the declared `project` / `project_label` figures, instead of the rollup of the finer grain; identity, `contributors_active` and the target panel stay from the rollup, `data_origin` becomes `preaggregated`, and `ql-stream`/`ql-stream-label` follow. For **single-market** sources whose project-wide figure is the client's own number (the three Churchill projects: objective/market comes from the weekly overall file, contributor from the per-rater file). Safeguards: skipped when the project has sibling segments; an `objective`/`objective_label` level spanning more than one market (or an UNMAPPED rater next to the market) keeps its rollup for that week, with a warning. Validation is loud: not a list of known levels, or a level whose source grain (`project` for standard levels, `project_label` for label ones) is not declared in `source_grains`, fails the item with a `ValueError`. |
| `sheet_name` | No | Project-level (not per-level) sheet name to read when a matched source file is `.xlsx`/`.xls`. Passed straight through to `pipeline_utils.load_df_from_filepath`. Omit to keep the default behaviour (try sheet `spotcheck_data`, else `sheet[0]`). Set this whenever the source workbook's tab order isn't guaranteed — a missing named sheet raises instead of silently falling back, since for PREAGGREGATED the tab is a hard requirement, not a best-effort guess. It's project-level rather than per-level because `file_pattern` is the cache key for loaded files; if two levels shared a pattern but declared different sheet names, only the first-loaded one would apply. |

A key in `source_grains` (or its `aggregation_levels` fallback) that is **not** one of the six QL
levels is a loud, item-failing `ValueError` raised at transform time — there is no longer a legacy
CSV fallback for unrecognised level names (the historical `smr-*`/`dmp-*`/`uqv2-*` OLAP report
identifiers from the retired SQL layer are **not** valid keys anymore). `"stream"` **is** a valid key
(the domain is `cfg.ALL_QL_LEVELS`, not just the six `cfg.QL_LEVELS`): `ql-stream` (2026-08) is a real
seventh QL table living in `cfg.QL_SQL_ONLY_LEVELS`, deliberately outside the `cfg.QL_LEVELS`
finest-to-coarsest cascade chain — declaring it means the module's own `generate_report("stream",
...)` output is written as-is (the real per-queue split); `build_ladder()` never generically rolls up a
`QL_SQL_ONLY_LEVELS` member in either direction, because PO↔rating_queue is many-to-many for any
engine, not a coarsening. If you do NOT declare it, `ql-stream` is still written (2026-09) as the
queue-less cut of your `objective` rows (`rating_queue_name` NULL, one row per PO, measures copied
verbatim), the same table the SQL path produces for a transformer with no queue signal. The **label
ladder** keys (`"contributor_label"`, `"objective_label"`, `"workflow_label"`, `"project_label"`,
`cfg.QL_LABEL_LEVELS`, 2026-09) are valid too: declare the finest label grain your source carries
(e.g. the Churchill modules declare `contributor_label` and `project_label`, pointing at the same
`file_pattern` as `contributor`/`project`) and the coarser label levels roll up generically; declare
none and every label table is written as the `label` NULL copy of its standard twin. `"stream_label"`
(stream's label twin, key queue/PO/label) is declare-only like `"stream"`; undeclared, it is derived
from your `objective_label` rows with the queue NULL. Label-ladder rows must leave
`jobs_total`/`jobs_correct` NA and carry no target panel (see CLAUDE.md). See CLAUDE.md's QL table
ladder section.

**How it behaves:** every time a source file changes (detected by the normal snapshot/enqueue hashing), the transform stage re-globs the weekly folder for each declared `file_pattern` and hands the concatenated result to the project's reshape module. There's no "pending/incomplete" state — as more daily files arrive over the week, each new enqueue event simply recomputes the aggregate over the larger set of files, converging to the final correct numbers. A run before any matching file has arrived yet produces no output for that level (not an error).

**Cascade (`preaggregated_engine.build_ladder`):** a reshape module isn't required to produce every
level — it typically ships one or two grains, and the rest of the ladder is filled in automatically,
walking `cfg.QL_LEVELS` finest to coarsest:
- A **declared** level always wins outright, written as-is (`data_origin="preaggregated"`) — even
  where a rollup could reproduce it, the module's own numbers are ground truth for its own grain.
- A level **coarser** than at least one already-produced level but not itself declared is derived:
  first offered to the reshape module via the `CASCADE_LEVELS_HANDLED` opt-in protocol (a
  module-level set naming levels it wants to compute itself, called with the finest
  already-produced ladder frame as `combined_df`; declining with `NotImplementedError`/`ValueError`
  falls through), otherwise the generic `_rollup()` derives it (`data_origin="preaggregated_rollup"`)
  — summed additive counters, distincts recomputed exactly where possible, the named metric panel
  recomputed by `_recompute_metric_panel()` (mirrors the four `level_*.sql` templates — see the
  cross-reference comments in those files).
- A level **finer** than every declared grain can never be derived — rolling up loses information
  that can't be un-lost — and stays absent for the item (logged once, not an error).
- `ql-project` is skipped with a warning whenever sibling segments of the same mercury project are
  present — the SQL path (`ql_sync.process_ql_item`) owns that level's cross-segment recompute and
  would otherwise race this write on the same shared file.

The reshape logic itself is project-specific (too heterogeneous across sources to express declaratively) and lives in `pipeline_lib/project_transformers/mod_<pipeline_project_id>_<Codename>.py` — the **same package and naming convention** `ADHOC` uses (`pipeline_utils.resolve_project_module()`), just a different, per-level contract:

```python
# pipeline_lib/project_transformers/mod_<pipeline_project_id>_<Codename>.py
import pandas as pd

def generate_report(level: str, combined_df: pd.DataFrame, weekdatestr: str, project_metadata: dict) -> pd.DataFrame:
    """combined_df is the concatenation of every file currently matching this level's
    file_pattern (or, when called by the cascade under the CASCADE_LEVELS_HANDLED protocol for a
    level this module didn't declare, the finest already-produced ladder DataFrame instead). The
    returned DataFrame IS a real QL table for `level` (one of cfg.QL_LEVELS): it is written via
    ql_sync.write_ql_table (dual parquet+CSV, owner_id=Pipeline Project ID, with the matching data_origin)
    into the same ladder as the DuckDB-derived levels, and is consumed unchanged downstream. `level`
    is guaranteed to be a QL_LEVELS member by the caller - raise ValueError/NotImplementedError for
    any level this module doesn't produce (the caller falls back to the generic rollup for cascade
    calls; for a top-level source_grains entry it fails the item)."""
    if level == "contributor":
        ...
    elif level == "project":
        ...
    return report_df
```

Every produced level lands in the QL ladder proper (`Data_Tables/{parquet,csv}/`) exactly like the
DuckDB-derived levels, so Power BI needs no changes to consume it — there is no more legacy
`agg-<level>` CSV output; the trailing `data_origin` column (`"preaggregated"` /
`"preaggregated_rollup"`) is how a declared row is told apart from a cascaded one, and from the SQL
path's own `"eval"` rows for a different project. The legacy `olap_sync`/CQR machinery that once
consumed OLAP-named report CSVs is gone entirely.

This is conceptually the same pattern previously used ad hoc for two legacy projects (which
overrode `smr-workflow`/`smr-rater-label` on top of an otherwise-normal granular pipeline) —
`PREAGGREGATED` generalizes it into a DSL-declared module for projects that have no granular pipeline
at all.

### Pattern: one file per workflow, workflow identity in the filename

Some sources deliver **one file per workflow per week** and carry the workflow/market identity
only in the **filename**, not in any column (e.g. a per-market audit export where every row's
`queue` column is a constant like `"production"`). This is the shape of project
`a01TR00000hKP4qYAGn1` (WG Search Measurement — Page Quality Eval), whose reshape module
`mod_a01TR00000hKP4qYAG-1_Teapot.py` is the reference implementation: it declares `contributor`
(from a per-audit `qa_report` tab, which does carry an `annotator_id`) and `objective` (from an
already rater-aggregated `Overview` tab) as its two source grains — `label`/`job` stay absent for
it (finer than every declared grain, per the cascade rule above).

Two consequences shape how the module is written:

- **The engine concatenates and drops the filename.** `preaggregated_engine.get_combined_df()` globs
  a level's `file_pattern` and `pd.concat`s every match into one frame *without* a source-file
  column — so the passed `combined_df` cannot tell the workflows/markets apart. The module therefore
  **re-globs the weekly folder itself** (via `pipeline_utils.get_week_folder` + `glob`, reading the
  same `file_pattern` back out of `module_config`, under its legacy key name `aggregation_levels` for
  this project) and emits one row per file, deriving `market` from the filename. The engine's
  `combined_df` is used only as a "there is at least one matching file this week" gate. This mirrors
  `_load_pattern` in `mod_a01Hs00001q1a2VIAQ.py`.
- **Omit `sheet_name` on purpose.** With `sheet_name` set, the engine's gate does an *exact* sheet
  match and a casing/whitespace change in the delivered tab name fails the whole level (zero
  output). Leaving it unset lets the gate read `sheet[0]` (always present), while the module does
  its **own robust tab resolution** — normalise (`strip`/`lower`/collapse-spaces), match the target
  name exactly, then fall back to a `contains` match — and its own robust header normalisation.
  Put robustness in the module, not in the engine's gate.

See the worked recipe in
[dsl-authoring-guide.md](dsl-authoring-guide.md#95-module-recipe--preaggregated).

---

## Complete Examples

### Example 1 — HALO project with explicit rubric

```json
{
  "files_filter": {
    "begins_with": "HALO_",
    "ends_with": ".csv"
  },
  "dataset_type": "HALO",
  "module": "HALO",
  "module_config": {
    "rename_columns": [
      { "from": "Annotator ID", "to": "SRT Annotator ID" }
    ],
    "info_columns": {
      "rater_id_column":        "SRT Annotator ID",
      "auditor_id_column":      "Vendor Auditor ID",
      "job_id_column":          "SRT Job ID",
      "submission_date_column": "Time (PT)",
      "vendor_tag_column":      "Vendor Tag",
      "workflow_column":        "Queue Name",
      "manual_score_column":    "Vendor Manual QA Score"
    },
    "rubric": [
      {
        "rubric_extended": "Mentions the Advertiser",
        "rubric_name":     "mentions_advertiser",
        "rubric_penalty":  25
      },
      {
        "rubric_extended": "Incorrect Ad Category",
        "rubric_name":     "incorrect_ad_category",
        "rubric_penalty":  50
      }
    ]
  }
}
```

### Example 2 — GENERIC audit with mixed auditor column types

```json
{
  "files_filter": {
    "begins_with": "audit_export_",
    "ends_with": ".csv"
  },
  "dataset_type": "HALO-LIKE",
  "module": "GENERIC",
  "module_config": {
    "info_columns": {
      "rater_id_column":   "Annotator ID",
      "auditor_id_column": "Auditor ID",
      "job_id_column":     "Annotation Job ID",
      "job_date_column":   "Annotation Date And Time"
    },
    "quality_methodology": "audit",
    "labels": [
      {
        "label_name":          "url_classification",
        "rater_label_column":  "Annotation URL Classification",
        "auditor_label_column":"Audit URL Classification",
        "auditor_column_type": "answer",
        "weight":              1.0
      },
      {
        "label_name":          "is_correct_flag",
        "auditor_label_column":"KPI: Is Classification Correct?",
        "auditor_column_type": "agreement",
        "weight":              1.0
      },
      {
        "label_name":          "has_error_flag",
        "auditor_label_column":"KPI: Has Annotation Error?",
        "auditor_column_type": "disagreement",
        "weight":              0.0
      }
    ]
  }
}
```

### Example 3 — GENERIC multi-review with roster remapping

```json
{
  "files_filter": {
    "begins_with": "multi_review_",
    "ends_with":   ".csv"
  },
  "dataset_type": "ADAP",
  "module":       "GENERIC",
  "module_config": {
    "workflow_map": "roster.csv",
    "info_columns": {
      "rater_id_column": "actor_id",
      "job_id_column":   "entity_id",
      "job_date_column": "submission_date"
    },
    "quality_methodology": "multi",
    "data_structure":      "pivoted",
    "labels": [
      { "label_name": "sentiment",   "rater_label_column": "Sentiment Rating",  "weight": 1.0 },
      { "label_name": "fluency",     "rater_label_column": "Fluency Rating",     "weight": 1.0 },
      { "label_name": "metadata_ok", "rater_label_column": "Metadata OK",        "weight": 0.0 }
    ]
  }
}
```

### Example 4 — GENERIC unpivoted multi-review with label weights

```json
{
  "files_filter": {
    "ends_with": ".csv"
  },
  "dataset_type": "MULTI-UNPIVOTED",
  "module":       "GENERIC",
  "module_config": {
    "info_columns": {
      "rater_id_column": "reviewer_id",
      "job_id_column":   "job_id"
    },
    "quality_methodology":   "multi",
    "data_structure":        "unpivoted",
    "label_column":          "question",
    "rater_response_column": "answer",
    "excluded_labels":       ["internal_comment", "reviewer_note"],
    "label_weights": {
      "fluency":      1.0,
      "adequacy":     1.0,
      "terminology":  0.5,
      "formatting":   0.0
    }
  }
}
```

### Example 5 — GENERIC outcome (HALO-like data, pass/fail only)

```json
{
  "files_filter": {
    "begins_with": "qa_export_",
    "ends_with":   ".csv"
  },
  "dataset_type": "HALO-LIKE",
  "module":       "GENERIC",
  "module_config": {
    "info_columns": {
      "rater_id_column":   "Annotator ID",
      "auditor_id_column": "Auditor ID",
      "job_id_column":     "Annotation Job ID",
      "job_date_column":   "Annotation Date And Time"
    },
    "quality_methodology":             "outcome",
    "outcome_column":                  "Is Job Successful?",
    "discard_if_empty":                true,
    "positive_outcome":                "TRUE",
    "positive_outcome_case_sensitive": false
  }
}
```

---

## Data Validation Behaviour

Validation happens inside each transformer before the data is written to Parquet. Invalid rows are dropped and their counts are recorded in the ingestion report (`.txt` file next to the raw data).

### Date Parsing (`convert_tricky_date`)

Accepts dates in virtually any format:
1. `dateutil.parser.parse` with `fuzzy=True` (handles most human-readable formats)
2. `pd.to_datetime` with standard ISO / locale formats
3. Excel serial number (float days since 1899-12-30)

Returns `None` on failure → row is dropped.

### ID Validation (`id_format_check`)

Accepts a value as a valid contributor or job ID only if:
- It is a digit-only string or integer.
- It contains **more than 10 digits**.
- It does not use exponential notation (`e`/`E`).

This guards against Excel silently converting long numeric IDs to scientific notation (e.g. `1.23456789E+18`).

Returns `pd.NA` on failure → row is dropped.

---

## Key Constraints and Gotchas

- **JSON in Excel.** The `_project_config` cell must be valid JSON. Use double quotes for strings. Single quotes, trailing commas, and Python-style `True`/`False` will cause a parse error and the project will be processed with an empty config.

- **Case sensitivity.** File filters are case-sensitive by default. `"begins_with": "HALO_"` will not match `halo_file.csv`.

- **Rubric penalty normalisation.** HALO penalties can be written as integers (`25`), decimals (`0.25`), or percentage strings (`"25%"`). Values ≥ 1 are automatically divided by 100. Do not mix formats within the same rubric.

- **Weight 0 labels.** Labels with `"weight": 0` are included in the output (they appear in per-label reports) but contribute zero to the weighted score calculation. Use this for informational labels that should not affect the quality score.

- **Missing `job_date_column`.** If omitted in GENERIC `info_columns`, all rows in the file will be assigned the reporting week date as their job date. This means all data will appear in a single `content_week`.

- **Roster file location.** `workflow_map` and `email_srt_map` filenames are resolved relative to the raw data week folder, not the project folder. Place the file in every week folder that needs it, or use a symlink/copy strategy.

- **Rater exclusion file is not a DSL file.** `_exclusion.csv`/`_exclusion.xlsx` in the week folder is
  picked up for every project regardless of `files_filter` and never treated as raw data. Don't name a
  raw export `exclusion*`. Only the Training rows' IDs are used when the file has a role column.

- **ID stripping.** HALO transformer strips leading `'` characters from ID columns (a common Excel artefact). GENERIC does not. If your GENERIC project has quoted IDs, add a `replace_strings` pre-processing step.
