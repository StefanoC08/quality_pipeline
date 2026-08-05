import os
from pathlib import Path
from dotenv import load_dotenv

env_path = Path("folderpath.env.local")
load_dotenv(dotenv_path=env_path)

RAWDATA_ROOT_PATH = os.getenv("RAWDATA_ROOT_PATH", "C:\\rawdata")
PIPELINE_ROOT_PATH = os.getenv("PIPELINE_ROOT_PATH", "C:\\dashboard")
CQR_ROOT_PATH = os.getenv("CQR_ROOT_PATH", "C:\\cqr")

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
"""
PIPELINE_ROOT_PATH
├── Data_Process
│   ├── queues
│   └── logs
|
├── Data_Transformed
|   └── Parquet
│       ├── <projectid-1>_<project-name-1>
|       |   └── <yyyy-mm-dd>
|       |       ├── <projectid-1>_<yyyy-mm-dd>_<string>_C<yyyymmdd>.parquet
|       |       └── <projectid-1>_<yyyy-mm-dd>_<string>_C<yyyymmdd>.parquet
|       └── ...
|
└── OLAP_Export
    ├── <projectid-1>_<project-name-1>
    │   ├── <yyyy-mm-dd>
    │   ...
    │   └── <yyyy-mm-dd>
    ...
    ├── <projectid-n>_<project-name-n>
    ├── project_masterfile.xlsx (*)
    └── snapshot_rawdata_folders.csv (*)
"""

DATA_PROCESS_DIR = "Data_Process"
DATA_LOG_DIR_PATH = os.path.join(PIPELINE_ROOT_PATH, DATA_PROCESS_DIR)

DATA_TRANSFORMED_DIR = "Data_Transformed"
DATA_TRANSFORMED_DIR_PATH = os.path.join(PIPELINE_ROOT_PATH, DATA_TRANSFORMED_DIR)
DATA_PARQUET_DIR_PATH = os.path.join(DATA_TRANSFORMED_DIR_PATH)

UQV2_DIR = "UniversalQualityV2"
UQV2_DIR_PATH = os.path.join(PIPELINE_ROOT_PATH, UQV2_DIR)

OLAP_DIR = "OLAP_Export"
OLAP_EXPORT_DIR_PATH = os.path.join(PIPELINE_ROOT_PATH, OLAP_DIR, "Export")


# Project Masterfile

PROJECT_INFO_FILE = "project_masterfile.xlsx"
PROJECT_INFO_FILE_PATH = os.path.join(PIPELINE_ROOT_PATH, OLAP_DIR, PROJECT_INFO_FILE)


# Queues and Buffers

SNAPSHOT_FILE = "snapshot_rawdata_folders.csv"
SNAPSHOT_FILE_PATH = os.path.join(PIPELINE_ROOT_PATH, OLAP_DIR, SNAPSHOT_FILE)

QUEUE_TRANSFORMATION_FILE = "transformation_queue.csv"
QUEUE_TRANSFORMATION_FILE_PATH = os.path.join(PIPELINE_ROOT_PATH, DATA_PROCESS_DIR, QUEUE_TRANSFORMATION_FILE)

QUEUE_LOOKUP_CACHE_FILE = "queue_lookup_cache.csv"
QUEUE_LOOKUP_CACHE_FILE_PATH = os.path.join(PIPELINE_ROOT_PATH, OLAP_DIR, QUEUE_LOOKUP_CACHE_FILE)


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


# Dataset Header
# "ANY" is a reserved sentinel (handled in pipeline_utils.check_dataset_type, not a real
# entry here) that skips header validation entirely - for AGGREGATE projects whose source
# files don't match any declared shape.
DATASET_HEADER = {
    "HALO":         ["SRT Annotator ID", "Vendor Auditor ID", "SRT Job ID", "Time (PT)", "Vendor Tag"],

    "GALA":         ["annotator_id", "auditor_id", "task_id", "task_name", "audit_status", "rubric_answer", "QA_score", "original_submission_time"],

    "SPOTCHECK":    ["project_id", "queue", "job_id", "actor_id", "review_date", "label", "ground_truth", "is_spotcheck"],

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
START_DATE_DEFAULT = "2025-07-01"

# Output
OUTPUT_LEGACY = 1
OUTPUT_UQV2 = 1

# Base Code Map
BASE_CODE_MAP = {
    "Halo": "halo",
    "Multi-review": "multi",
    "Audit": "audit",
    "Multi-review ordinal": "ordm"
}


# Universal Quality V2 Schema
# Column order and fixed dtype, enforced after reindexing so every UQv2 Parquet
# file shares the same physical schema (otherwise columns that are absent for one
# module - e.g. HALO has no rater_response/confusion_type - get inferred as
# float64-all-NaN, which conflicts with the string/bool dtype other modules produce
# for the same column and breaks multi-file reads in DuckDB).
UQ_V2_DTYPES = {
    "mercury_project_id": "string",
    "segment": "string",
    "pipeline_project_id": "string",
    "reporting_week": "string",
    "content_week": "string",
    "queue_id": "string",
    "queue_name": "string",
    "workflow": "string",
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
}