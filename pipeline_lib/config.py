import os
from pathlib import Path
from dotenv import load_dotenv

# Resolved relative to the repo root (not the CWD) so the env file is found no matter
# which directory the pipeline is launched from.
_repo_root = Path(__file__).resolve().parent.parent
_env_path = _repo_root / ".env"
load_dotenv(dotenv_path=_env_path)

if not _env_path.exists():
    # RAWDATA_ROOT_PATH/PIPELINE_ROOT_PATH fall back to defaults below that often match
    # the real junctions, so a missing .env can otherwise go unnoticed for a long time -
    # MODE_* creds silently stay unset, --cache-sync silently fails, and every objective
    # lookup silently resolves to UNMAPPED. Loud on purpose.
    print(
        f"[config] WARNING: no .env found at {_repo_root} - "
        "MODE_* credentials and PBI_REFRESH_WEBHOOK_URL are unset; the objective/target "
        "cache cannot refresh from Mode and every lookup will resolve to UNMAPPED."
    )

RAWDATA_ROOT_PATH = os.getenv("RAWDATA_ROOT_PATH", "c:/quality_raw_data")
PIPELINE_ROOT_PATH = os.getenv("PIPELINE_ROOT_PATH", "c:/quality_pipeline")

# RawData Directory Tree
"""
RAWDATA_ROOT_PATH
└── <projectid>_<projectfullname>
    ├── WE <yyyy.mm.dd>
    ├── WE <yyyy.mm.dd>
    ...
    └── WE <yyyy.mm.dd>
"""

# Pipeline Directory Tree
r"""
PIPELINE_ROOT_PATH                   (c:\quality_pipeline -> junction to the SharePoint library)
├── project_master_list.xlsx         <- project registry (control file, user-maintained)
│
├── Data_Tables                      the table ladder (parquet canonical + csv for Power BI)
│   ├── parquet
│   │   └── <owner_id>/<yyyy-mm-dd>/
│   │       ├── <owner_id>_<yyyy-mm-dd>_<label>_C<yyyymmdd>_ql-eval.parquet  (level 0, transform output)
│   │       └── <owner_id>_<yyyy-mm-dd>_ql-<level>.parquet                (levels 1-6, --ql output)
│   └── csv
│       └── <owner_id>/<yyyy-mm-dd>/<owner_id>_<yyyy-mm-dd>_ql-<level>.csv   (levels 1-6 only:
│                                    the eval table stays parquet-only to save space)
│
└── Pipeline_State                   mutable state
    ├── queues                       (snapshot_rawdata_folders.csv, transformation_queue.csv)
    ├── cache                        (queue_lookup_cache.csv)
    └── logs                         (pipeline.log*)
"""

# State area (Pipeline_State), under the PIPELINE_ROOT (c:\quality_pipeline junction ->
# SharePoint "Quality Pipeline" library). A missing snapshot file here silently restarts
# the snapshot lineage at snapshot_id=1 and compare_rawdata_snapshots() re-enqueues the
# entire raw-data history.
PIPELINE_STATE_DIR = "Pipeline_State"
PIPELINE_STATE_PATH = os.getenv("PIPELINE_STATE_PATH") or os.path.join(PIPELINE_ROOT_PATH, PIPELINE_STATE_DIR)
QUEUES_DIR_PATH = os.path.join(PIPELINE_STATE_PATH, "queues")
STATE_CACHE_DIR_PATH = os.path.join(PIPELINE_STATE_PATH, "cache")
STATE_LOGS_DIR_PATH = os.path.join(PIPELINE_STATE_PATH, "logs")

DATA_LOG_DIR_PATH = STATE_LOGS_DIR_PATH

# QL table ladder output area (Data_Tables). Constants are inert until the --ql stage
# runs: nothing creates these folders at import time.
DATA_TABLES_DIR = "Data_Tables"
DATA_TABLES_DIR_PATH = os.path.join(PIPELINE_ROOT_PATH, DATA_TABLES_DIR)
QL_PARQUET_DIR_PATH = os.path.join(DATA_TABLES_DIR_PATH, "parquet")
QL_CSV_DIR_PATH = os.path.join(DATA_TABLES_DIR_PATH, "csv")

# QL levels, finest to coarsest. File tag = f"ql-{level}".
# This exact tuple/order is also the cascade order preaggregated_engine.build_ladder()
# walks to roll up levels a PREAGGREGATED reshape module didn't declare, and the
# Granularity DSL domain (pipeline_utils.py) - do not add "queue" (or any other
# QL_SQL_ONLY_LEVELS member) here, since it is not part of this coarsening chain.
QL_LEVELS = ("label", "job", "contributor", "objective", "workflow", "project")

# Levels that are NOT part of the standard finest-to-coarsest coarsening chain above -
# "stream" (ql-stream) is a rollup by (rating_queue_name, project_objective_id), parallel
# to "contributor"/"objective" rather than another rung between them, because
# PO<->rating_queue is many-to-many, not hierarchical (see level_stream.sql). This is why
# it is excluded from QL_LEVELS: the generic _rollup() in preaggregated_engine can never
# derive a real per-queue split (in either direction) for ANY project, SQL or
# PREAGGREGATED - the limitation is topological, not "PREAGGREGATED has no queue data".
# A PREAGGREGATED module MAY declare "stream" directly via source_grains if its raw
# source carries that grain - build_ladder() picks up a declared QL_SQL_ONLY_LEVELS
# member as-is (data_origin="preaggregated") but never uses it as a rollup source/target
# for the standard chain. When NOT declared, build_ladder() still writes ql-stream as the
# degenerate queue-less cut of "objective" (rating_queue_* NULL, one row per PO, measures
# copied verbatim - preaggregated_engine.derive_stream_from_objective(), 2026-09): the
# same table level_stream.sql yields for an eval project with no queue signal, so every
# project has a ql-stream. On the eval/SQL path it is always derived
# (pipeline_lib/sql/levels/, ql_sync.py).
#
# (2026-08: the sibling "queue" level - keyed (rating_queue_name, market), PO excluded -
# was removed once ql-stream covered the queue-drilldown need end to end; see git history
# for level_queue.sql if that market-consolidated rollup is ever needed again.)
#
# "stream_label" (ql-stream-label, 2026-09) is stream's label-ladder twin: keyed
# (rating_queue_name, project_objective_id, label), same label-ladder rules (jobs_* NULL,
# no target panel, label-based score). Like "stream" it is outside every coarsening chain
# (PO<->queue is many-to-many), so it is declare-only for PREAGGREGATED modules; when not
# declared, build_ladder() writes the degenerate cut the SQL path would produce: from
# "objective_label" with rating_queue_* NULL when the module declared a label grain, else
# from "stream" with label NULL (QL_LABEL_TWIN).
QL_SQL_ONLY_LEVELS = ("stream", "stream_label")

# The LABEL LADDER (2026-09): a second coarsening chain parallel to
# contributor/objective/workflow/project with `label` added to every key (file tags
# ql-contributor-label, ql-objective-label, ql-workflow-label, ql-project-label), for
# projects that need per-label scores per rater/market (e.g. the Churchill double-review
# feeds, where each "question" is a label). "label" itself (ql-label, job x rater x
# label) is the shared base of BOTH chains and is not repeated here. Rules, fixed by
# design: jobs_total/jobs_correct are always NULL in these tables (a job spans several
# labels - summing per-label job counters would double count), so score is label-based
# for every base; no target panel (targets are per-objective, not per-label).
# label -> objective -> workflow -> project IS a genuine coarsening, so - unlike "stream"
# - preaggregated_engine.build_ladder() rolls this chain up generically from whatever
# label grain a module declares via source_grains; a module declaring NO label grain gets
# degenerate label=NULL copies of its standard levels (QL_LABEL_TWIN, one per level), so
# every project carries the same table set. Order = cascade order, finest first.
QL_LABEL_LEVELS = ("contributor_label", "objective_label", "workflow_label", "project_label")

# Label level -> its standard-chain twin (same key minus `label`): the source of the
# degenerate label=NULL rows above, and the level whose column set each label level
# mirrors (minus the target panel, plus `label`).
QL_LABEL_TWIN = {
    "contributor_label": "contributor",
    "objective_label": "objective",
    "workflow_label": "workflow",
    "project_label": "project",
    "stream_label": "stream",  # in QL_SQL_ONLY_LEVELS, not QL_LABEL_LEVELS (no coarsening chain)
}

# Every level valid on the eval/SQL path (QL_LEVELS plus the SQL-only additions above
# plus the label ladder). Use this, not QL_LEVELS, wherever "is this a real level the
# SQL runner can produce" is the question (runner.py's IMPLEMENTED_LEVELS /
# unknown-level check, ql_sync.py's PER_ITEM_LEVELS, the source_grains domain).
# preaggregated_engine.py walks QL_LEVELS and QL_LABEL_LEVELS as two separate chains.
ALL_QL_LEVELS = QL_LEVELS + QL_SQL_ONLY_LEVELS + QL_LABEL_LEVELS

# Levels keyed by mercury_project_id (cross-segment) rather than pipeline_project_id:
# owner folder = mercury id, no segment_name column, recomputed from every sibling
# segment by ql_sync.process_ql_item (and written by the PREAGGREGATED engine only for
# single-segment projects).
QL_PROJECT_GRAIN_LEVELS = ("project", "project_label")

# Eval table: the highest-granularity table of the ladder ("level 0"). Its parquet lives in
# the same canonical branch as the ql-* tables (Data_Tables\parquet - the *_ql-eval.parquet
# and *_ql-*.parquet name patterns never collide in the globs). PARQUET ONLY, no CSV
# twin (space-saving decision).
EVAL_PARQUET_DIR_PATH = QL_PARQUET_DIR_PATH

# PREAGGREGATED module output area (see preaggregated_engine.process_preaggregated_item):
# every source_grains level a reshape module declares or the engine derives via
# build_ladder()/_rollup() is a real QL table, written via ql_sync.write_ql_table into
# the same <project>/<week>/ structure as the SQL-derived ql-* tables (the filename
# patterns never collide). There is no legacy CSV path left - every PREAGGREGATED level
# key must be one of cfg.QL_LEVELS.
OLAP_EXPORT_DIR_PATH = QL_CSV_DIR_PATH


# Project Masterfile
# project_master_list.xlsx at the ROOT of the pipeline tree (user-placed). Read at
# import time by several modules and written via Excel COM by project_lookup.py.

PROJECT_INFO_FILE = "project_master_list.xlsx"
PROJECT_INFO_FILE_PATH = os.path.join(PIPELINE_ROOT_PATH, PROJECT_INFO_FILE)


# Queues and Buffers

SNAPSHOT_FILE = "snapshot_rawdata_folders.csv"
SNAPSHOT_FILE_PATH = os.path.join(QUEUES_DIR_PATH, SNAPSHOT_FILE)

QUEUE_TRANSFORMATION_FILE = "transformation_queue.csv"
QUEUE_TRANSFORMATION_FILE_PATH = os.path.join(QUEUES_DIR_PATH, QUEUE_TRANSFORMATION_FILE)

QUEUE_LOOKUP_CACHE_FILE = "queue_lookup_cache.csv"
QUEUE_LOOKUP_CACHE_FILE_PATH = os.path.join(STATE_CACHE_DIR_PATH, QUEUE_LOOKUP_CACHE_FILE)


# Objective / Target Lookup Cache (SQLite)
#
# Rebuilt from Mode at the start of every pipeline iteration, so it holds no state worth
# preserving. It deliberately does NOT live under PIPELINE_ROOT_PATH: that tree is
# SharePoint-synced, and a synced sqlite file risks corruption (the sync can copy the .db
# mid-transaction and leaves stale lock files behind). Local disk, override with CACHE_DB_PATH.
CACHE_DB_PATH = os.getenv("CACHE_DB_PATH") or str(
    Path(__file__).resolve().parent.parent / ".cache" / "objective_cache.sqlite"
)


# PowerBI Refresh Webhook
PBI_REFRESH_WEBHOOK = os.getenv("PBI_REFRESH_WEBHOOK_URL")


# Quality Intake (pipeline v2) upload of the raw files, until the v2 cutover (v2 ADRs 0050
# and 0053, pipeline_lib/intake/push.py). No INTAKE_API_TOKEN: the stage is disabled. The
# token's owner must be an Intake admin (source=legacy is refused to uploaders).
INTAKE_API_BASE_URL = os.getenv("INTAKE_API_BASE_URL", "https://falcon.appen.com/quality-intake/api").rstrip("/")
INTAKE_API_TOKEN = os.getenv("INTAKE_API_TOKEN")
# Once exceeded, no new segment-week is started (the remaining ones stay pending).
INTAKE_PUSH_MAX_SECONDS = int(os.getenv("INTAKE_PUSH_MAX_SECONDS", "1800"))
# Intake refuses earlier weeks (v2 ADR 0047).
INTAKE_EARLIEST_WEEK = "2026-10-02"
INTAKE_PUSH_STATE_FILE_PATH = os.path.join(QUEUES_DIR_PATH, "intake_push_state.json")
INTAKE_PUSH_ATTEMPTS_FILE_PATH = os.path.join(QUEUES_DIR_PATH, "intake_push_attempts.csv")
INTAKE_PUSH_FILES_FILE_PATH = os.path.join(QUEUES_DIR_PATH, "intake_push_files.csv")


# Dataset Header
# "ANY" is a reserved sentinel (handled in pipeline_utils.check_dataset_type, not a real
# entry here) that skips header validation entirely - for AGGREGATE projects whose source
# files don't match any declared shape.
DATASET_HEADER = {
    "HALO":         ["SRT Annotator ID", "Vendor Auditor ID", "SRT Job ID", "Time (PT)", "Vendor Tag"],

    "GALA":         ["annotator_id", "auditor_id", "task_id", "task_name", "audit_status", "rubric_answer", "QA_score", "original_submission_time"],

    "UQD":          ["actor_id", "quality_actor_id", "job_id", "review_ds", "queue_name", "decision_data", "quality_decision_data", "extracted_label"],

    "CVS":          ["sample_ds", "entity_id", "rater_id", "routing_name", "rater_decision_data", "auditor_decision_data", "confusion_type", "config"],
    
    "UQD-LIKE":     ["actor_id", "decision_data", "decision_id", "job_final_derived_state", "job_id", "last_review_ds", "queue_name"],
    
    "HALO-LIKE":    ["Annotator ID", "Annotation Date And Time", "Annotation Job ID", "Annotation AHT s", "Audit Date And Time", "Is Job Successful?"],
    
    "MULTI-UNPIVOTED": ["job_id", "reviewer_id", "question", "answer"],

    "MAHOGANY":      ["Email", "SRT ID", "Judgement", "Date", "Market", "Judgement Count"],

    "ADAP":         ["_unit_id", "_created_at", "_worker_id", "_tainted", "_channel"],

    "QF":           ["jobAlias", "jobStatus", "unitId", "source.job_id"],

    "FALCON_NOTES": ["job_id", "actor_id", "decision_data", "queue_name", "For Accuracy_apply all"],

    "OOPS_EXPORT": ["jobStatus", "jobTitle", "projectId", "contributor_data_actor_id", "contributor_data_queue_name"],

    # Minimal common core of the old (srt_annotator_id + ds) and new (annotator_id/srt_user_id +
    # submitted_pt) Melody exports; the module itself checks the rater/date columns.
    "MELODY_EXPORT": ["srt_job_id", "response_id", "payload"],
}


# Default Start Date for Data Processing (won't process data before this date)
START_DATE_DEFAULT = "2026-05-01"

# Base Code Map
BASE_CODE_MAP = {
    "Halo": "halo",
    "Multi-review": "multi",
    "Audit": "audit",
    "Multi-review ordinal": "ordm"
}


# Eval table schema (level 0 of the ladder; ex "Universal Quality V2")
# Column order and fixed dtype, enforced after reindexing so every eval parquet
# file shares the same physical schema (otherwise columns that are absent for one
# module - e.g. HALO has no rater_response/confusion_type - get inferred as
# float64-all-NaN, which conflicts with the string/bool dtype other modules produce
# for the same column and breaks multi-file reads in DuckDB).
EVAL_DTYPES = {
    "mercury_project_id": "string",
    "segment": "string",
    "pipeline_project_id": "string",
    "reporting_week": "string",
    "content_week": "string",
    # rating queue = where the RATER worked (UQD queue_*, HALO "SRT Queue ID"): the
    # objective resolver's signal. audit queue = where the audit happened (HALO's plain
    # "Queue Name", historically called "workflow") - kept for reference, less useful.
    "rating_queue_id": "string",
    "rating_queue_name": "string",
    "audit_queue_name": "string",
    "job_date": "string",
    "rater_id": "string",
    "auditor_id": "string",
    "job_id": "string",
    "job_override_score": "float64",
    "job_manual_score": "float64",
    "label": "string",
    "rater_response": "string",
    "auditor_response": "string",
    "is_label_correct": "boolean",
    "is_label_binary": "boolean",
    "confusion_type": "string",
    "weight": "float64",
    "rubric_credit": "float64",
    "scoring_methodology": "string",
    "pipeline_base": "string",
    "pipeline_methodology": "string",
    "pipeline_metric": "string",
    "pipeline_project_target": "float64",
    # Frozen at transform time. Since the Mercury cutover (2026-11-16) `market` is resolved
    # SRT id -> market on the Falcon roster (pipeline_lib/lookups/market_resolution.py;
    # 'UNMAPPED' when it does not resolve) and is the key of the objective grain;
    # project_objective_id/name are INFORMATIONAL only (the Mercury PO of the rater's roster
    # row, 'UNMAPPED' when absent/ambiguous). Older parquet carries the Mercury-resolved
    # values; parquet lacking the columns reads as NULL via the runner's input view.
    # market_overridden: the market did not come from the roster (DSL market_signal won, the
    # rater was resolved from the signal, or a workflow_map roster CSV overrode it).
    # market_signal: the raw per-row market declared by the DSL `market_signal` (as read);
    # market_rule: the resolver rule that decided the row's market.
    "project_objective_id": "string",
    "project_objective_name": "string",
    "market": "string",
    "market_overridden": "boolean",
    "market_signal": "string",
    "market_rule": "string",
}