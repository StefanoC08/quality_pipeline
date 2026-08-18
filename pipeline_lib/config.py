import os
from pathlib import Path
from dotenv import load_dotenv

# Resolved relative to the repo root (not the CWD) so the env file is found no matter
# which directory the pipeline is launched from. `.env` is the canonical name; the
# legacy `folderpath.env.local` is still read as a fallback (never overriding).
_repo_root = Path(__file__).resolve().parent.parent
_env_path = _repo_root / ".env"
_legacy_env_path = _repo_root / "folderpath.env.local"
load_dotenv(dotenv_path=_env_path)
load_dotenv(dotenv_path=_legacy_env_path, override=False)

if not _env_path.exists() and not _legacy_env_path.exists():
    # RAWDATA_ROOT_PATH/PIPELINE_ROOT_PATH fall back to defaults below that often match
    # the real junctions, so a missing .env can otherwise go unnoticed for a long time -
    # MODE_* creds silently stay unset, --cache-sync silently fails, and every objective
    # lookup silently resolves to UNMAPPED. Loud on purpose.
    print(
        f"[config] WARNING: no .env or folderpath.env.local found at {_repo_root} - "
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
│                                    + AGGREGATE report CSVs (legacy format, temporary)
│
└── Pipeline_State                   mutable state
    ├── queues                       (snapshot_rawdata_folders.csv, transformation_queue.csv)
    ├── cache                        (queue_lookup_cache.csv)
    └── logs                         (pipeline.log*)

Legacy tree (frozen, c:\dashboard - reachable with USE_PIPELINE_STATE=0):
  Data_Process/ (queue+logs), Data_Transformed/ (legacy parquet), UniversalQualityV2/,
  OLAP_Export/{project_masterfile.xlsx, snapshot_rawdata_folders.csv, Export/}
"""

DATA_PROCESS_DIR = "Data_Process"

# State area (Pipeline_State) - the DEFAULT layout since the move to the new
# PIPELINE_ROOT (c:\quality_pipeline junction -> SharePoint "Quality Pipeline" library).
# Set USE_PIPELINE_STATE=0 only to run against an old-style tree (e.g. the frozen
# c:\dashboard): there the state files live in OLAP_Export/ and Data_Process/. A missing
# snapshot file at the active path silently restarts the snapshot lineage at
# snapshot_id=1 and compare_rawdata_snapshots() re-enqueues the entire raw-data history.
PIPELINE_STATE_DIR = "Pipeline_State"
PIPELINE_STATE_PATH = os.getenv("PIPELINE_STATE_PATH") or os.path.join(PIPELINE_ROOT_PATH, PIPELINE_STATE_DIR)
QUEUES_DIR_PATH = os.path.join(PIPELINE_STATE_PATH, "queues")
STATE_CACHE_DIR_PATH = os.path.join(PIPELINE_STATE_PATH, "cache")
STATE_LOGS_DIR_PATH = os.path.join(PIPELINE_STATE_PATH, "logs")
USE_PIPELINE_STATE = os.getenv("USE_PIPELINE_STATE", "1") == "1"

DATA_LOG_DIR_PATH = STATE_LOGS_DIR_PATH if USE_PIPELINE_STATE else os.path.join(PIPELINE_ROOT_PATH, DATA_PROCESS_DIR)

# QL table ladder output area (Data_Tables). Constants are inert until the --ql stage
# runs: nothing creates these folders at import time.
DATA_TABLES_DIR = "Data_Tables"
DATA_TABLES_DIR_PATH = os.path.join(PIPELINE_ROOT_PATH, DATA_TABLES_DIR)
QL_PARQUET_DIR_PATH = os.path.join(DATA_TABLES_DIR_PATH, "parquet")
QL_CSV_DIR_PATH = os.path.join(DATA_TABLES_DIR_PATH, "csv")

# QL levels, finest to coarsest. File tag = f"ql-{level}".
QL_LEVELS = ("label", "job", "contributor", "objective", "workflow", "project")

# Legacy parquet area: no longer written (retired with the old report layer). The
# constants remain only for the ad-hoc readers of the frozen history
# (sql/TOFIX_query_map_info.py, utils/TOFIX_map_workflow_label.py).
DATA_TRANSFORMED_DIR = "Data_Transformed"
DATA_TRANSFORMED_DIR_PATH = os.path.join(PIPELINE_ROOT_PATH, DATA_TRANSFORMED_DIR)
DATA_PARQUET_DIR_PATH = os.path.join(DATA_TRANSFORMED_DIR_PATH)

# Eval table: the highest-granularity table of the ladder ("level 0"). Its parquet lives in
# the same canonical branch as the ql-* tables (Data_Tables\parquet - the *_ql-eval.parquet
# and *_ql-*.parquet name patterns never collide in the globs). PARQUET ONLY, no CSV
# twin (space-saving decision). The legacy tree keeps the old UniversalQualityV2 folder
# for reading frozen history with USE_PIPELINE_STATE=0.
LEGACY_EVAL_DIR = "UniversalQualityV2"
EVAL_PARQUET_DIR_PATH = (
    QL_PARQUET_DIR_PATH
    if USE_PIPELINE_STATE
    else os.path.join(PIPELINE_ROOT_PATH, LEGACY_EVAL_DIR)
)

# PREAGGREGATED module output area (see preaggregated_engine.process_preaggregated_item):
# every source_grains level a reshape module declares or the engine derives via
# build_ladder()/_rollup() is a real QL table, written via ql_sync.write_ql_table into
# the same <project>/<week>/ structure as the SQL-derived ql-* tables (the filename
# patterns never collide). There is no legacy CSV path left - every PREAGGREGATED level
# key must be one of cfg.QL_LEVELS. Legacy layout: OLAP_Export\Export.
OLAP_DIR = "OLAP_Export"
OLAP_EXPORT_DIR_PATH = (
    QL_CSV_DIR_PATH
    if USE_PIPELINE_STATE
    else os.path.join(PIPELINE_ROOT_PATH, OLAP_DIR, "Export")
)


# Project Masterfile
# New layout: project_master_list.xlsx at the ROOT of the pipeline tree (user-placed).
# Legacy layout (USE_PIPELINE_STATE=0): the old project_masterfile.xlsx in OLAP_Export.
# Read at import time by several modules and written via Excel COM by project_lookup.py.

PROJECT_INFO_FILE = "project_master_list.xlsx"
PROJECT_INFO_FILE_PATH = (
    os.path.join(PIPELINE_ROOT_PATH, PROJECT_INFO_FILE)
    if USE_PIPELINE_STATE
    else os.path.join(PIPELINE_ROOT_PATH, OLAP_DIR, "project_masterfile.xlsx")
)


# Queues and Buffers
# Legacy locations by default; Pipeline_State/ locations once USE_PIPELINE_STATE=1
# (see the migration note above — copy the files BEFORE flipping the switch).

SNAPSHOT_FILE = "snapshot_rawdata_folders.csv"
SNAPSHOT_FILE_PATH = (
    os.path.join(QUEUES_DIR_PATH, SNAPSHOT_FILE)
    if USE_PIPELINE_STATE
    else os.path.join(PIPELINE_ROOT_PATH, OLAP_DIR, SNAPSHOT_FILE)
)

QUEUE_TRANSFORMATION_FILE = "transformation_queue.csv"
QUEUE_TRANSFORMATION_FILE_PATH = (
    os.path.join(QUEUES_DIR_PATH, QUEUE_TRANSFORMATION_FILE)
    if USE_PIPELINE_STATE
    else os.path.join(PIPELINE_ROOT_PATH, DATA_PROCESS_DIR, QUEUE_TRANSFORMATION_FILE)
)

QUEUE_LOOKUP_CACHE_FILE = "queue_lookup_cache.csv"
QUEUE_LOOKUP_CACHE_FILE_PATH = (
    os.path.join(STATE_CACHE_DIR_PATH, QUEUE_LOOKUP_CACHE_FILE)
    if USE_PIPELINE_STATE
    else os.path.join(PIPELINE_ROOT_PATH, OLAP_DIR, QUEUE_LOOKUP_CACHE_FILE)
)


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


# === LEGACY-SUPPORT (TEMPORARY) — remove this block when the old PBI dashboard is retired ===
# Root folder for the smr-*/uqv2-quality-rater legacy report stub
# (pipeline_lib/legacy_support.py). Feeds the OLD, frozen Power BI dashboard only -
# unrelated to Data_Tables/the QL ladder. Default None means the feature is off: no
# .env entry, no legacy CSVs written, no warnings. See CLAUDE.md "Temporary legacy
# support (smr-*)" for the full gating story (masterfile `_legacy_id` column + this
# var, both required).
LEGACY_EXPORT_ROOT_PATH = os.getenv("LEGACY_EXPORT_ROOT_PATH") or None
# `.env` also carries LEGACY_RAWDATA_ROOT_PATH - reserved for a future legacy raw-data
# input path (masterfile `_legacy_raw_path` column, same story). NOT read here or
# anywhere else yet: do not add code against it until that's built.
# === LEGACY-SUPPORT END ===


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
    "raw_data_pretransform_json": "string",
    "scoring_methodology": "string",
    "pipeline_base": "string",
    "pipeline_methodology": "string",
    "pipeline_metric": "string",
    "pipeline_project_target": "float64",
    # Frozen at transform time from the objective cache (project-objective-plan.md §3.1).
    # UNMAPPED when the cache does not resolve; historical parquet lacking these columns
    # reads as NULL via union_by_name. For projects that ship a roster list map with the
    # raw data (workflow_map), the roster's per-rater market OVERRIDES the cache-derived
    # one and market_overridden flags the rows where that happened.
    "project_objective_id": "string",
    "project_objective_name": "string",
    "market": "string",
    "market_overridden": "boolean",
}