

import os
import sys

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

import pipeline_lib.pipeline_utils as pu
from pipeline_lib.queues import SnapshotManager, TransformationQueueManager
import pipeline_lib.config as cfg
import pandas as pd
import re
import json

RAW_DATA_ROOT = cfg.RAWDATA_ROOT_PATH


# --- Setup queues
SNAPSHOT_QUEUE_FILE = cfg.SNAPSHOT_FILE_PATH
TRANSFORMATION_QUEUE_FILE = cfg.QUEUE_TRANSFORMATION_FILE_PATH
snapshot_queue = SnapshotManager(SNAPSHOT_QUEUE_FILE)
transformation_queue = TransformationQueueManager(TRANSFORMATION_QUEUE_FILE)


# --- Setup Project List
PROJECT_MASTERFILE = cfg.PROJECT_INFO_FILE_PATH
project_list_df = pu.load_project_info(PROJECT_MASTERFILE, active_only=False)


# --- Logger
import logging
logger = logging.getLogger(__name__)


WEEK_FIRST = '2026-01-02'
WEEK_LAST = '2026-01-16'



######## Compare snapshots ########

def compare_rawdata_snapshots():
    print(f"[INFO] Comparing Snapshots")
    logger.info(f"Comparing Snapshots")

    current_snapshot_id = snapshot_queue.get_last_snapshot_no()
    previous_snapshot_id = None

    if current_snapshot_id is None:
        # Snapshot doesnt exist, Abort
        logger.warning(f"Cannot compare snapshots: snapshot not found.")
        print(f"[WARNING] Cannot compare snapshots: snapshot not found.")
        return None
    

    current_df = snapshot_queue.get_snapshot(current_snapshot_id)
    current_df = current_df[current_df["has_weekly_data"] == True].copy()
    
    # Keep only relevant columns
    relevant_columns = [
        "project_id",
        "project_name",
        "data_week",
        "folder_hash",
        "has_weekly_data",
        "valid_files_list"
    ]
    current_df = current_df[relevant_columns].copy()
    
    if previous_snapshot_id is None:
        logger.warning(f"Previous rawdata log missing or empty. Returning all available weeks with data, for processing.")
        print("[WARNING] Previous rawdata log missing or empty. Returning all available weeks with data, for processing.")
        previous_df = pd.DataFrame(columns=current_df.columns)

    
    # Safe casting
    current_df["data_week"] = pd.to_datetime(current_df["data_week"], errors="coerce")
    previous_df["data_week"] = pd.to_datetime(previous_df["data_week"], errors="coerce")

    # Drop invalid dates before date-range filtering/comparison
    current_df = current_df[current_df["data_week"].notna()].copy()
    previous_df = previous_df[previous_df["data_week"].notna()].copy()

    # Filter data_week range (inclusive) if at least one boundary is specified
    week_first_dt = pd.to_datetime(WEEK_FIRST) if WEEK_FIRST else None
    week_last_dt = pd.to_datetime(WEEK_LAST) if WEEK_LAST else None

    if week_first_dt is not None and week_last_dt is not None and week_first_dt > week_last_dt:
        raise ValueError(
            f"Invalid date range: WEEK_FIRST ({WEEK_FIRST}) is after WEEK_LAST ({WEEK_LAST})."
        )

    if week_first_dt is not None or week_last_dt is not None:
        left = week_first_dt if week_first_dt is not None else pd.Timestamp.min
        right = week_last_dt if week_last_dt is not None else pd.Timestamp.max
        current_df = current_df[current_df["data_week"].between(left, right, inclusive="both")].copy()
    
    current_df["project_id"] = current_df["project_id"].astype(str).str.strip()
    previous_df["project_id"] = previous_df["project_id"].astype(str).str.strip()

    current_df["folder_hash"] = current_df["folder_hash"].astype(str).str.strip()
    previous_df["folder_hash"] = previous_df["folder_hash"].astype(str).str.strip()

    # Merge
    merged = pd.merge(
        previous_df,
        current_df,
        on=["project_id", "data_week"],
        how="right",
        suffixes=("_prev", "_curr")
    )
    
    # Safe casting
    merged["has_weekly_data_prev"] = (
        merged["has_weekly_data_prev"]
        .astype("boolean")
        .fillna(False)
        .astype(bool)
    )

    merged["has_weekly_data_curr"] = (
        merged["has_weekly_data_curr"]
        .astype("boolean")
        .fillna(False)
        .astype(bool)
    )

    
    # Find rows where weekly data availability has changed
    differing_rows = merged[(
        merged["folder_hash_prev"] != merged["folder_hash_curr"]
    )].copy()

    enqueued_items = []

    for _, row in differing_rows.iterrows():
        items = pu.compare_files_list(row["valid_files_list_prev"], row["valid_files_list_curr"])
        for item in items:
            enqueued_items.append({
                "snapshot_id": current_snapshot_id,
                "project_id": row["project_id"],
                "project_name": row["project_name_curr"],
                "data_week": row["data_week"].strftime("%Y-%m-%d"),
                "filename": item["filename"]
            })

    # Format: result [snapshot_id, project_id, project_name, data_week, filename]
    
    # Store to Transformation Queue
    i = 0
    for item in enqueued_items:
        print(f"[{i+1}/{len(enqueued_items)}] Enqueuing {item['filename']} | {item['project_id']} ({item['project_name']}) // {item['data_week']}")
        logger.info(f"[{i+1}/{len(enqueued_items)}] Enqueuing {item['filename']} | {item['project_id']} ({item['project_name']}) // {item['data_week']}")
        transformation_queue.push(item)
        i += 1

    #transformation_queue.append_df(enqueued_items)

    print(f"[INFO] Comparing Snapshots: Done. Enqueued {len(enqueued_items)} new files.")
    logger.info(f"Comparing Snapshots: Done. Enqueued {len(enqueued_items)} new files.")


compare_rawdata_snapshots()
