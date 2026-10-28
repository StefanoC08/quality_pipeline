# DSL Authoring Guide — AI-Assisted Project Config

> **Audience:** an LLM (or human) tasked with producing a valid `_project_config` JSON
> value for a new project in `project_master_list.xlsx`.
>
> **Read this with:** [`dsl-reference.md`](dsl-reference.md) (formal spec) and
> [`pipeline.md`](pipeline.md) (pipeline context).
>
> **Output of this guide:** one valid JSON object that goes into the `_project_config`
> cell. No code changes are required for standard cases.

---

## 0. Mental Model — Read This First

The pipeline ingests one or more weekly raw files per project, validates them, and
transforms them into the canonical eval table (`EVAL_DTYPES`, parquet-only), from which the
QL table ladder (six levels, parquet + CSV) is derived for Power BI. Every project gets exactly
one `_project_config` JSON object. That object tells the pipeline:

1. **Which files to pick up** (`files_filter`).
2. **What shape the data has** (`dataset_type`) — used to verify the file header.
3. **Which transformer module to run** (`module`) — picks the Python module.
4. **How the module should interpret the data** (`module_config`) — module-specific.

If any of these four are wrong, the file is either rejected at snapshot time
(`files_filter` / `dataset_type` mismatch) or fails at transform time
(`module` / `module_config` mismatch). There is **no schema validation step** —
the pipeline silently passes an empty config (`{}`) if the JSON cannot be parsed.

---

## 1. Authoring Procedure (Follow in Order)

When asked to write a `_project_config`, work through these steps. Do **not**
skip ahead — each step narrows the choices for the next.

### Step 1 — Identify the data source family

Ask (or infer from filename + column headers) which **dataset family** the raw
file belongs to. The answer determines both `dataset_type` and (almost always)
`module`.

| If the raw file looks like… | `dataset_type` | Default `module` |
|---|---|---|
| HALO admin tool export (has `SRT Annotator ID`, `Vendor Tag`, `Time (PT)`) | `HALO` | `HALO` |
| GALA export (has `annotator_id`, `audit_status`, `rubric_answer`, `QA_score`) | `GALA` | `GALA` |
| UQD platform export (has `actor_id`, `decision_data`, `quality_decision_data`) | `UQD` | `UQD` |
| UQD-like export (has `actor_id`, `decision_data`, `last_review_ds`) | `UQD-LIKE` | `UQD` |
| CVS export (has `sample_ds`, `entity_id`, `rater_decision_data`) | `CVS` | `CVS` |
| ADAP unit export (has `_unit_id`, `_worker_id`, `_channel`) | `ADAP` | `GENERIC` or `ADHOC` |
| HALO-like custom (has `Annotator ID`, `Annotation Job ID`, `Is Job Successful?`) | `HALO-LIKE` | `GENERIC` |
| Long-format multi-review (has `job_id`, `reviewer_id`, `question`, `answer`) | `MULTI-UNPIVOTED` | `GENERIC` |
| Pre-aggregated metrics only, no per-job/per-rater rows | `ANY` (or a matching type) | `PREAGGREGATED` (requires new reshape module) |
| None of the above | — | `ADHOC` (requires new Python file) |

**Authoritative reference for required columns:** `pipeline_lib/config.py` →
`DATASET_HEADER`. If the user gives you column headers, check them against this
dictionary before assigning a `dataset_type`. The header check requires the
declared columns to be a **subset** of the file's columns; extra columns are OK.

### Step 2 — Identify the quality methodology

Ask (or infer from the project's purpose):

| Methodology | Meaning | Use when |
|---|---|---|
| **Rubric audit** | Auditor scores a job against multiple weighted rubric entries | HALO / GALA projects |
| **Audit (per-label)** | Auditor's response is compared against rater's response per label | Audits in CVS / UQD / GENERIC |
| **Multi-review** | Multiple raters answer; no auditor | UQD / GENERIC multi |
| **Outcome / pass-fail** | One column states whether the job passed | HALO-like simple QA |

The methodology drives `module_config.quality_methodology` (for GENERIC / UQD /
CVS) and the project's `_project_base` masterfile column (`halo` / `multi` /
`audit`).

### Step 3 — Build `files_filter`

Goal: pick **only** the raw files this project produces, **nothing else**.
Filtering is case-sensitive by default and anchored. The three matching keys
combine into:

```
^<begins_with>.*<contains[0]>.*<contains[1]>.*…<ends_with>$
```

| Want… | Use |
|---|---|
| Project codename in the prefix | `"begins_with": "MyCodename_"` |
| Two substrings in order | `"contains": ["audit", "v2"]` |
| Restrict extension | `"ends_with": ".csv"` (or `".xlsx"` for Excel) |
| No prefix restriction | Omit `begins_with` (matches `^.*…`) |
| Match all files | All three matching keys empty or omitted |
| Case-insensitive matching | Add `"match_case_insensitive": true` (default `false`) |

**Rules:**
- Items in `contains` are matched **in order**. `["audit", "v2"]` matches
  `foo_audit_x_v2.csv` but not `foo_v2_audit.csv`.
- Files containing the substring `notused` are **always** dropped before the
  filter runs. You don't need to handle that.
- A roster/email-map file living in the same week folder must **not** match the
  filter — give the raw data a distinctive prefix or extension.

### Step 4 — Pick `module`

Default to the module suggested in Step 1's table. Choose `GENERIC` over
`HALO`/`UQD`/`CVS` only when:
- The data does not match the source platform's native header layout, **or**
- You need explicit `info_columns` / `labels` mapping not supported by the
  native module.

Choose `ADHOC` only when none of the standard methodologies can express the
transformation. ADHOC requires creating `pipeline_lib/project_transformers/mod_<pipeline_project_id>_<Codename>.py`
with a `transform(df, project_metadata) -> (df, stats_dict)` function — flag
this to the user as a code change.

### Step 5 — Write `module_config`

Use the recipe matching the chosen `module` (sections 4–9 below). Each recipe
lists required keys, optional keys, and a worked example.

### Step 6 — Add pre-processing if needed

If the raw file has known issues (wrong column names, stray quotes, mismatched
strings), add one or more of: `rename_columns`, `replace_strings`,
`replace_regex` (section 3). Pre-processing runs **before** the module
transformer.

### Step 7 — Validate

Run through the [checklist in section 10](#10-final-validation-checklist).

---

## 2. Top-Level Skeleton

Every valid `_project_config` follows this shape:

```json
{
  "files_filter": { "begins_with": "", "contains": [], "ends_with": "" },
  "dataset_type": "<TYPE>",
  "module":       "<MODULE>",
  "module_config": {
    "rename_columns": [],
    "replace_strings": [],
    "replace_regex": [],
    "workflow_map":   "<optional roster filename>",
    "email_srt_map":  "<optional email-map filename>",
    "...module-specific keys..."
  }
}
```

The `module_config` body varies by module. Sections 4–9 spell each one out.

---

## 3. Pre-processing Directives (common to all modules)

These run in the order shown, **before** the module's transformer is called.

### 3.1 `rename_columns`

Rename a column before any other processing. Silently skipped if `from` is
missing in the dataframe.

```json
"rename_columns": [
  { "from": "last_review_ds", "to": "review_ds" }
]
```

**Use when:** the source system changed a column name but the data is otherwise
unchanged.

### 3.2 `replace_strings`

Literal find-and-replace on string columns.

```json
"replace_strings": [
  { "find": "Approved ", "replace": "Approved", "columns": ["Vendor Tag"] }
]
```

**Use when:** raw data has stray whitespace, encoded entities, or stale label
values that need normalising before the comparison logic runs.

### 3.3 `replace_regex`

Regex find-and-replace. Remember JSON requires double-escaped backslashes
(`\\d`, not `\d`).

```json
"replace_regex": [
  {
    "pattern": "(?<=[a-zA-Z])'(?=[a-zA-Z])",
    "replace": "’",
    "columns": ["extracted_label", "quality_extracted_label"]
  }
]
```

**Common idiom (UQD projects):** replace `'` between letters with `’` so that
JSON inside `decision_data` parses cleanly.

### 3.4 `workflow_map` (roster remap)

```json
"workflow_map": "roster.csv"
```

The named file must be placed in the **week folder** (next to the raw data).
At transform time the pipeline reads it, heuristically detects an ID column
and a market column (matching `XX-XX`), and remaps the output `workflow`
column to the rater's market. Rows whose rater ID is missing from the roster
are **dropped**.

Triggered by the dispatcher's `workflow_map_list` (auto-populated from
`workflow_map`). You do not need to set `workflow_map_list` yourself.

### 3.5 `email_srt_map`

```json
"email_srt_map": "email_map.csv"
```

Maps the raw `Email` column to a numeric `srtid`. Unmatched rows are dropped.
Used by projects whose raw data identifies raters by email instead of ID.
The source column defaults to `Email`; override it with
`"email_srt_map_column": "<raw email column>"`. The transformer must read
the resulting `srtid` column as its rater ID.

---

## 4. Module Recipe — `HALO`

Use for HALO admin tool exports. `dataset_type` **must** be `"HALO"`.

### Minimum config

```json
{
  "files_filter":  { "ends_with": ".csv" },
  "dataset_type":  "HALO",
  "module":        "HALO",
  "module_config": {}
}
```

With an empty `module_config`, the transformer auto-detects info columns
(falls back to default HALO column names) and auto-generates the rubric by
back-computing penalties from rows where one rubric column is non-zero.
**Use the empty form only when the file uses the default HALO column layout
and the rubric can be inferred.**

### Optional: explicit `info_columns`

Use when the file uses non-default column names.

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

**Required keys:** `rater_id_column`, `auditor_id_column`, `job_id_column`,
`submission_date_column`, `vendor_tag_column`.
**Optional keys:** `workflow_column` (defaults to `"default_workflow"` if
absent), `manual_score_column` (defaults to NA).

### Optional: explicit `rubric`

Use when:
- You want stable rubric names that survive auto-detection changes, **or**
- The auto-detection heuristic cannot resolve penalties (e.g. all rows have
  multiple non-zero rubric columns).

```json
"rubric": [
  { "rubric_extended": "Mentions the Advertiser", "rubric_name": "mentions_advertiser", "rubric_penalty": 25 },
  { "rubric_extended": "Incorrect Ad Category",    "rubric_name": "incorrect_ad_category", "rubric_penalty": 50 }
]
```

**Penalty notation:** integer (`25`), decimal (`0.25`), or percentage string
(`"25%"`). Values ≥ 1 are interpreted as percentages and divided by 100. Do
**not** mix conventions within the same rubric.

**`rubric_name` must be unique.** Each entry becomes one output label (the HALO
module renames the raw column to `r_<rubric_name>` and unpivots it), so two entries
sharing a name are not merged: the second is suffixed (`_2`, `_3`, ...) with a
warning in the transform log. There is no "many raw columns → one label" grouping.

**Freezing an auto-detected rubric.** Run one transform without `rubric`, copy the
`rubric_used` list from the ingestion report into the DSL (dropping the module's own
`default_rubric`/`freetext_auditor_comment` entries), and keep the auto-generated
`rubric_name` slugs verbatim so the output labels stay continuous with the weeks
already in the eval parquet.

### Output schema (set automatically)
`workflow`, `job_date`, `rater_id`, `auditor_id`, `job_id`, `job_correct`,
`job_manual_score`, `rubric`, `factor`, `rubric_penalty`, `rubric_score`.
Only jobs where `Vendor Tag` is non-empty survive (unaudited rows are
dropped).

---

## 5. Module Recipe — `GENERIC`

Use for projects that don't fit a native module. `quality_methodology`
**must** be one of `"audit"`, `"multi"`, `"outcome"`.

### 5.A Methodology `"audit"` (pivoted)

The raw file has one rater column and one auditor column per label, side by
side. The module compares them and computes `is_correct`.

```json
{
  "files_filter":  { "begins_with": "audit_export_", "ends_with": ".csv" },
  "dataset_type":  "HALO-LIKE",
  "module":        "GENERIC",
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
        "label_name":           "url_classification",
        "rater_label_column":   "Annotation URL Classification",
        "auditor_label_column": "Audit URL Classification",
        "auditor_column_type":  "answer",
        "weight":               1.0
      },
      {
        "label_name":           "is_url_correct",
        "auditor_label_column": "KPI: Is URL classified correctly?",
        "auditor_column_type":  "agreement"
      },
      {
        "label_name":           "has_error_flag",
        "auditor_label_column": "KPI: Has Annotation Error?",
        "auditor_column_type":  "disagreement"
      }
    ]
  }
}
```

| `auditor_column_type` | Behaviour |
|---|---|
| `"answer"` | Auditor column holds the correct answer. `rater_label_column` is **required**. `is_correct` = strict string equality (case-sensitive after strip). |
| `"agreement"` | Auditor column is a boolean flag. **Omit** `rater_label_column` — it's synthesised. `is_correct = True` when the flag is truthy. |
| `"disagreement"` | Inverse of `"agreement"`. `is_correct = False` when the flag is truthy. |

Recognised truthy values: `1, true, yes, y, t, agree, correct`, plus any
non-zero numeric. Recognised falsy values: `0, false, no, n, f, disagree,
incorrect`.

**Weights:** optional per label; default `1.0`. Use `"weight": 0` for
informational labels that should appear in reports but not affect the
quality score.

### 5.B Methodology `"multi"` + `data_structure: "pivoted"`

Multiple rater-only label columns, no auditor.

```json
"module_config": {
  "info_columns": {
    "rater_id_column": "actor_id",
    "job_id_column":   "entity_id",
    "job_date_column": "job_date"
  },
  "quality_methodology": "multi",
  "data_structure":      "pivoted",
  "labels": [
    { "label_name": "sentiment", "rater_label_column": "Sentiment Rating", "weight": 1.0 },
    { "label_name": "fluency",   "rater_label_column": "Fluency Rating",   "weight": 1.0 }
  ]
}
```

### 5.C Methodology `"multi"` + `data_structure: "unpivoted"`

Long format — each row already has one label and one answer.

```json
"module_config": {
  "info_columns": {
    "rater_id_column": "reviewer_id",
    "job_id_column":   "job_id"
  },
  "quality_methodology":   "multi",
  "data_structure":        "unpivoted",
  "label_column":          "question",
  "rater_response_column": "answer",
  "excluded_labels":       ["main_image", "media", "videos"],
  "label_weights": {
    "fluency":      1.0,
    "adequacy":     1.0,
    "formatting":   0.0
  }
}
```

- `label_column` and `rater_response_column` are **required**.
- `excluded_labels` drops rows whose label value is in the list.
- `label_weights` overrides the default weight of `1.0` per label.

### 5.D Methodology `"outcome"`

A single pass/fail column per job. Output uses HALO's schema (with a
synthetic `default_rubric`) so it is processed downstream (`fact_halo.sql` at QL time)
like a HALO project.

```json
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
```

- `outcome_column` is **required**.
- `discard_if_empty` (default `true`) drops rows with a blank outcome.
- `positive_outcome` (default `true`) is the value that means "job passed".
- `positive_outcome_case_sensitive` (default `false`) controls comparison.

### GENERIC `info_columns` reference

| Key | Required for | Notes |
|---|---|---|
| `rater_id_column` | All | — |
| `auditor_id_column` | `audit`, `outcome` | Not needed for `multi`. |
| `job_id_column` | All | — |
| `job_date_column` | Optional | If omitted, all rows get the reporting week date → single `content_week`. |
| `workflow_column` | Optional | Defaults to `"default_workflow"` for every row. |

---

## 6. Module Recipe — `UQD`

Use for native UQD exports. `dataset_type` must be `"UQD"` or `"UQD-LIKE"`.

### Minimum config

```json
{
  "files_filter":  { "begins_with": "uqd_", "ends_with": ".csv" },
  "dataset_type":  "UQD",
  "module":        "UQD",
  "module_config": {
    "quality_methodology": "audit",
    "use_extracted":       true,
    "excluded_labels":     [],
    "binary_labels":       []
  }
}
```

### Required keys

| Key | Values | Notes |
|---|---|---|
| `quality_methodology` | `"audit"`, `"multi"`, `"golden"` | `"audit"` and `"golden"` need auditor data. |
| `use_extracted` | `true` / `false` | `true` uses `extracted_label` / `quality_extracted_label`; `false` uses `decision_data` / `quality_decision_data` (and parses JSON). |

### Optional keys

| Key | Type | Description |
|---|---|---|
| `excluded_labels` | string[] | Labels to drop from the unpivoted output. |
| `excluded_queues` | string[] | Workflow values whose rows should be dropped entirely. |
| `exclude_if` | object[] | Raw-row filters, each shaped as `{"column": "...", "values": ["..."]}`. Rows matching a listed value are dropped before parsing; comparison is case-insensitive and trims whitespace. Missing columns have no effect. |
| `binary_labels` | object[] | Marks labels as binary so the QL fact derivation (`fact_*.sql`) can compute TP/FP/TN/FN. Each item: `{"label_name": "...", "binary_positive_value": "..."}`. |
| `label_weights` | object | Per-label weight override (defaults to 1.0). |
| `ignore_missing_auditor_id` | boolean | If true, missing auditor IDs are replaced with placeholder `999999999999` instead of dropping the row. |
| `use_provided_job_score` | boolean | If true and the file has an `is_correct` column, use it directly as `job_correct` instead of computing per-label correctness. |

### Tips

- `use_extracted: true` is the modern UQD shape — prefer it unless the
  project predates the extracted columns.
- For audit-type projects, expect to add `replace_regex` to fix curly-quote
  issues in JSON-encoded responses (see section 3.3).

---

## 7. Module Recipe — `CVS`

Use for native CVS exports. `dataset_type` must be `"CVS"`. CVS is always
audit methodology (auditor is encoded inside the JSON).

```json
{
  "files_filter":  { "begins_with": "cvs_", "ends_with": ".csv" },
  "dataset_type":  "CVS",
  "module":        "CVS",
  "module_config": {
    "excluded_labels": [],
    "binary_labels": [
      { "label_name": "Q1", "binary_positive_value": "yes_health" },
      { "label_name": "Q3", "binary_positive_value": "yes_religion" }
    ],
    "label_weights": {}
  }
}
```

- `excluded_labels`, `binary_labels`, `label_weights` work as in UQD.
- Rows with `workflow == "combined_routing"` are automatically dropped.

---

## 8. Module Recipe — `GALA`

Near-zero-config.

### GALA

```json
{
  "files_filter":  { "ends_with": ".csv" },
  "dataset_type":  "GALA",
  "module":        "GALA",
  "module_config": {}
}
```

GALA auto-detects info columns and rubric. Optional keys mirror HALO:
`info_columns` (with `audit_status_column` instead of `vendor_tag_column`),
`rubric`. GALA filters rows to keep only `auditor_organization` containing
"Appen" and drops rows where `auditor_id == rater_id`.

> SPOTCHECK was removed from the pipeline (2026-08): no project ever used it. The code is
> recoverable from git history.

---

## 9. Module Recipe — `ADHOC`

Use **only** when the transformation logic cannot be expressed in any other
module. Requires a code change.

```json
{
  "files_filter":  { ... },
  "dataset_type":  "<any valid type>",
  "module":        "ADHOC",
  "module_config": {}
}
```

To make it work, also create:

```
pipeline_lib/project_transformers/mod_<pipeline_project_id>_<Codename>.py
```

exporting:

```python
def transform(df: pd.DataFrame, project_metadata: dict) -> tuple[pd.DataFrame, dict]:
    stats = {}
    # custom logic — must produce the canonical column set
    return df_out, stats
```

Where `<pipeline_project_id>` is the **Pipeline Project ID** (the masterfile's `_pipeline_full_segment_id`: the Mercury Project ID plus the segment, e.g.
`a01Hs00001ocUa3IAE-0`), case sensitive, and `<Codename>` is the project codename.

---

## 9.5. Module Recipe — `PREAGGREGATED`

Use **only** when the source is **already aggregated externally** and has **no
granular (per-job / per-rater) rows** — e.g. a weekly workbook of pre-computed
pass rates or agreement percentages. These projects bypass the eval table / Parquet /
DuckDB entirely: the transform stage (`preaggregated_engine.py`) hands each declared level to the
reshape module, and every level it produces — declared or cascaded up the ladder — becomes a real
QL table (see below). Requires a code change (a reshape module). The legacy DSL value `"AGGREGATE"`
is still accepted and canonicalised to `"PREAGGREGATED"` at dispatch time — existing rows don't need
to be edited. Full contract:
[dsl-reference.md](dsl-reference.md#module-preaggregated).

```json
{
  "files_filter":  { "contains": ["Audit Data"], "ends_with": ".xlsx" },
  "dataset_type":  "ANY",
  "module":        "PREAGGREGATED",
  "module_config": {
    "source_grains": {
      "contributor": { "file_pattern": "*Audit Data*.xlsx" }
    }
  }
}
```

- **`dataset_type`**: reuse a real type from `DATASET_HEADER` if the source
  header happens to match one; otherwise use the sentinel **`"ANY"`**, which
  skips header validation (appropriate for pre-aggregated files that resemble
  no standard export). `"ANY"` means the `files_filter` is the *only* gate — a
  wrong file that matches the filter sails through to the module.
- **`source_grains`**: a dict keyed by a QL level name in `cfg.ALL_QL_LEVELS` — either one of the six
  standard levels (`label`/`job`/`contributor`/`objective`/`workflow`/`project`, i.e. `cfg.QL_LEVELS`)
  or `"stream"` (`cfg.QL_SQL_ONLY_LEVELS` — `ql-stream`, 2026-08: declare it if your source genuinely
  carries per-rating-queue-and-objective data; it is never rolled up by `build_ladder()`, since
  PO↔rating_queue is many-to-many, not a coarsening — if you don't declare it, `ql-stream` is written
  anyway as the queue-less cut of your `objective` rows, with `rating_queue_name` NULL), or a label-ladder
  grain (`"contributor_label"`/`"objective_label"`/`"workflow_label"`/`"project_label"`, `cfg.QL_LABEL_LEVELS`,
  2026-09: declare the finest one your source has — typically with the same `file_pattern` as its
  standard twin — and the coarser label levels roll up; declare none and they are written as `label`
  NULL copies of the standard levels; `"stream_label"` is declare-only like `"stream"` and otherwise
  derived from your `objective_label` rows with the queue NULL) — any other key is a loud
  `ValueError` at transform time; the historical `smr-*`/`dmp-*`/`uqv2-*` identifiers from the retired
  SQL report layer are **not** valid anymore. Declare **only** the finest/coarsest
  grain(s) this project's source can actually produce — `preaggregated_engine.build_ladder()`
  derives the rest of the ladder by cascade (coarser levels rolled up generically; finer levels than
  every declared grain stay absent — expected, not a bug — e.g. a source with no rater identity
  declares only `objective`/`workflow`/`project` and never appears in `ql-contributor`/`ql-label`/
  `ql-job`). The legacy key name `aggregation_levels` (identical shape) still works as a fallback —
  existing projects don't need to rename it.
- **`<level>.file_pattern`**: a `glob` (not regex) evaluated against the weekly
  `WE yyyy.mm.dd` folder. Every currently-present match is loaded and
  concatenated; re-runs **overwrite** the output as more daily files arrive.
- **`sheet_name`** (optional, project-level): named sheet for `.xlsx` sources.
  See the caveat below before setting it.

To make it work, also create:

```
pipeline_lib/project_transformers/mod_<pipeline_project_id>_<Codename>.py
```

(the **same** package and naming convention as `ADHOC` — there is no separate
`aggregate_transformers/` package) exporting a **per-level** function (different signature from
ADHOC's `transform`):

```python
def generate_report(level: str, combined_df: pd.DataFrame, weekdatestr: str,
                    project_metadata: dict) -> pd.DataFrame:
    # `level` is always one of the six QL levels here - return exactly the columns that
    # level's ql_sync.write_ql_table call expects (see the matching level_<level>.sql /
    # a sibling PREAGGREGATED module for the column list). Raise NotImplementedError/
    # ValueError for a level this module doesn't produce - a top-level source_grains entry
    # then fails the item; a cascade call (CASCADE_LEVELS_HANDLED) falls back to the
    # generic rollup instead.
    ...
```

Optionally, opt a module into computing one of its own cascade levels instead of the generic
rollup by declaring `CASCADE_LEVELS_HANDLED = {"workflow", ...}` at module scope — see
`preaggregated_engine.py`'s module docstring for the exact protocol.

**Sub-pattern — one file per workflow, identity in the filename.** When the
source delivers one file per workflow per week and the workflow/market name lives only
in the filename (not a column), the module must **re-glob the weekly folder
itself** to attribute one row per file — the engine concatenates all matches
into one frame and drops the filename. In that case **omit `sheet_name`** (so
the engine's "file present?" gate reads `sheet[0]` and can't fail on a tab-name
casing change) and do robust tab + header resolution *inside* the module.
Reference implementation: `mod_a01TR00000hKP4qYAG-1_Teapot.py` (declares `contributor` +
`objective`). Full rationale in
[dsl-reference.md](dsl-reference.md#pattern-one-file-per-workflow-workflow-identity-in-the-filename).

---

## 10. Final Validation Checklist

Before returning the JSON, walk through this list. Any **No** is a bug.

| # | Check |
|---|---|
| 1 | Top-level keys are exactly `files_filter`, `dataset_type`, `module`, `module_config`. |
| 2 | The JSON parses with `json.loads` — no trailing commas, no single quotes, no Python `True`/`False`/`None`. |
| 3 | `dataset_type` value appears in `DATASET_HEADER` (one of: HALO, GALA, ADAP, UQD, CVS, UQD-LIKE, HALO-LIKE, MULTI-UNPIVOTED, MAHOGANY, QF, FALCON_NOTES) — or the sentinel `ANY` for a `PREAGGREGATED` project whose pre-aggregated header matches none of them. |
| 4 | `module` is one of HALO, GENERIC, UQD, CVS, GALA, ADHOC, PREAGGREGATED (legacy value `AGGREGATE` also accepted). |
| 5 | `dataset_type` is compatible with `module` (e.g. UQD module with UQD or UQD-LIKE; GENERIC pairs naturally with HALO-LIKE / ADAP / MULTI-UNPIVOTED). |
| 6 | `files_filter` actually selects the project's raw files and excludes everything else (roster, email-map, screenshots, `*notused*`). |
| 7 | If `module == "GENERIC"`, `quality_methodology` is set to `"audit"`, `"multi"`, or `"outcome"`. |
| 8 | If `quality_methodology == "multi"`, `data_structure` is set to `"pivoted"` or `"unpivoted"`. |
| 9 | If `quality_methodology == "audit"` (GENERIC), every label has `auditor_label_column` and `auditor_column_type`. Labels with `auditor_column_type: "answer"` also have `rater_label_column`. |
| 10 | HALO rubric entries do not mix integer / decimal / percent notation. |
| 11 | If `workflow_map` or `email_srt_map` is set, the named file is dropped into each week folder. |
| 12 | `excluded_labels` / `excluded_queues` use the exact strings as they appear in the raw data (case-sensitive). |
| 13 | Regex patterns escape backslashes for JSON (`\\d`, not `\d`). |
| 14 | `module == "ADHOC"` ⇒ flag to the user that `mod_<pipeline_project_id>_<Codename>.py` must also be created. |
| 15 | `module == "PREAGGREGATED"` ⇒ `module_config.source_grains` is set (only the producible levels, each key one of `label`/`job`/`contributor`/`objective`/`workflow`/`project` — anything else is a `ValueError`) and a reshape module `project_transformers/mod_<pipeline_project_id>_<Codename>.py` exposing `generate_report(level, combined_df, weekdatestr, project_metadata)` must also be created. |
| 16 | The JSON has no embedded comments (`// …` or `/* … */`). |

---

## 11. Decision Flow (Quick Reference)

```
START
 │
 ├── Is the file a native HALO admin export?
 │      └── YES → module=HALO, dataset_type=HALO
 │              └── Default columns? rubric inferable? → module_config={}
 │              └── Else                              → declare info_columns and/or rubric
 │
 ├── Is the file a native UQD export?
 │      └── YES → module=UQD, dataset_type=UQD (or UQD-LIKE)
 │              └── methodology: audit (with auditor) | multi (without) | golden
 │              └── set use_extracted: true unless the file pre-dates extracted_label
 │
 ├── Is the file a native CVS export?
 │      └── YES → module=CVS, dataset_type=CVS
 │
 ├── Is it GALA, ADAP, or a HALO-like custom export?
 │      ├── GALA           → module=GALA, dataset_type=GALA, module_config={}
 │      └── Custom         → module=GENERIC, dataset_type=HALO-LIKE/ADAP/MULTI-UNPIVOTED
 │                          ├── pass/fail column                    → quality_methodology=outcome
 │                          ├── rater vs auditor per label          → quality_methodology=audit
 │                          ├── multi-rater, columns per label      → quality_methodology=multi, data_structure=pivoted
 │                          └── multi-rater, long format            → quality_methodology=multi, data_structure=unpivoted
 │
 ├── Pre-aggregated externally, no per-job/per-rater rows?
 │      └── YES → module=PREAGGREGATED, dataset_type=ANY (or a matching type)
 │              └── new project_transformers/mod_<pipeline_project_id>_<Codename>.py (generate_report per level)
 │
 └── None of the above
        └── module=ADHOC + new mod_<pipeline_project_id>_<Codename>.py
END
```

---

## 12. Common Mistakes (and How to Avoid Them)

| Mistake | Symptom | Fix |
|---|---|---|
| Single-quoted JSON or trailing commas | Config silently parsed as `{}` → empty transformation | Use a JSON linter before committing the cell. |
| Wrong `dataset_type` for the file | Files marked `invalid:<TYPE>` in snapshot, never enqueued | Check `config.py:DATASET_HEADER` — the declared columns must be a subset of the file header. |
| Case-insensitive expectation on `files_filter` | Files silently skipped | The filter is case-sensitive by default. Match the exact filename casing, or add `"match_case_insensitive": true` to the `files_filter` block. |
| Forgot to escape backslashes in `replace_regex` | Regex parse error or no matches | JSON requires `\\d`, `\\s`, etc. |
| Mixed percent / decimal in `rubric_penalty` | Penalties applied as fractions where you meant percents | Pick one notation per project. Values ≥ 1 are auto-divided by 100. |
| `auditor_column_type: "agreement"` with `rater_label_column` declared | Module ignores the rater column and synthesises responses → unexpected output | Omit `rater_label_column` for agreement / disagreement types. |
| ADHOC config but no `mod_<pipeline_project_id>_<Codename>.py` | Pipeline raises ImportError at transform time | Either drop the ADHOC and use a standard module, or land the Python file first. |
| Long contributor IDs stored as Excel scientific notation (`1.23E+18`) | All rows dropped with `skipped_invalid_id` | Re-export raw data with IDs as text, or use `replace_regex` upstream of the transformer. |
| Roster file matches the `files_filter` | Roster mistakenly enqueued as raw data | Give raw data a distinctive prefix/extension that the roster does not share. |

---

## 13. Worked End-to-End Example (AI prompt → JSON)

**Prompt:** "Create a `_project_config` for a new project. The raw files are
CSVs named like `acme_audit_v2_<week>.csv`. Columns are `Annotator ID`,
`Auditor ID`, `Annotation Job ID`, `Annotation Date And Time`,
`Annotation AHT s`, `Audit Date And Time`, `Is Job Successful?`. Each row
is one job; QA decides pass/fail. Pass means `Is Job Successful?` == `"TRUE"`
(case-insensitive). Skip rows where the outcome is blank."

**Walkthrough:**
- Step 1: columns match HALO-LIKE → `dataset_type = "HALO-LIKE"`.
- Step 2: single pass/fail column → outcome methodology → `module = "GENERIC"`.
- Step 3: prefix `acme_audit_v2_`, ends with `.csv`.
- Step 4: `module = "GENERIC"`, `quality_methodology = "outcome"`.
- Step 5: declare `info_columns` and outcome keys.
- Step 6: no pre-processing needed.

**Output:**

```json
{
  "files_filter": {
    "begins_with": "acme_audit_v2_",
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

## 14. When You Don't Have Enough Information

If the user cannot answer one of these questions, you cannot produce a valid
config. Ask before guessing:

1. What are the **exact** column names in the raw file? (Need them for
   `dataset_type` validation and `info_columns`.)
2. What is the **filename pattern** of the raw files? (Need it for
   `files_filter`.)
3. Is there an **auditor** column / auditor verdict, or only rater answers?
   (Picks methodology.)
4. For audits: is the auditor column a **direct answer** or a **boolean
   agreement flag**? (Picks `auditor_column_type`.)
5. For HALO/GALA: is there a **rubric** with known penalty weights, or
   should the pipeline infer them?
6. Is there a **roster** (rater → market) or **email→ID map** that needs
   to be applied? (Triggers `workflow_map` / `email_srt_map`.)
7. Are there labels / queues / workflows that should be **excluded**?

Quote each unanswered question explicitly so the user can fill them in
before you generate the final JSON.
