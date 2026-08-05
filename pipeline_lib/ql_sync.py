"""QL sync stage: materialise the 6-level quality ladder for every transformed item.

For each queue item with transform_status == "transformed" and ql_sync == "":
  levels 1-5 (label, job, contributor, objective, workflow) from the item's own
  (project, week) eval parquet; level 6 (project) recomputed from ALL currently
  available sibling segments (masterfile rows whose id stripped of the n<digit>
  suffix matches) - an idempotent overwrite that converges as segments arrive.

Every table is written twice: parquet (canonical, atomic tmp+replace) under
Data_Tables/parquet/ and CSV (utf-8-sig, Power BI-facing) under Data_Tables/csv/.

Queue outcomes are honest (unlike the legacy olap marker, which marked synced even on a
failed glob): "true" only when every level was written, "failed" on any error (re-run
via reset_ql_sync), "no_parquet" when nothing matches the glob (e.g. AGGREGATE items,
which are also pre-marked "aggregate" at transform time).
"""
import os

import pandas as pd

import pipeline_lib.config as cfg
import pipeline_lib.pipeline_utils as pu
from pipeline_lib.queues import TransformationQueueManager
from pipeline_lib.sql.levels import runner

# --- Logger
import logging
logger = logging.getLogger(__name__)

# --- Setup queues
transformation_queue = TransformationQueueManager(cfg.QUEUE_TRANSFORMATION_FILE_PATH)

# --- Setup Project List
project_list_df = pu.load_project_info(cfg.PROJECT_INFO_FILE_PATH, active_only=False)

# Levels written per item from its own parquet; 'project' is handled separately.
PER_ITEM_LEVELS = tuple(level for level in cfg.QL_LEVELS if level != "project")


def mercury_id_of(project_id: str) -> str:
    """The mercury project id of a masterfile row (registry column; the id itself when
    the row is not in the masterfile)."""
    match = project_list_df[project_list_df["project_id"].astype(str) == str(project_id)]
    if not match.empty:
        return str(match.iloc[0]["mercury_project_id"])
    return str(project_id)


def sibling_project_ids(project_id: str) -> list:
    """Masterfile rows belonging to the same mercury project (all its segments).
    Always contains project_id itself, even if absent from the masterfile."""
    mercury = mercury_id_of(project_id)
    mask = project_list_df["mercury_project_id"].astype(str) == mercury
    ids = project_list_df.loc[mask, "project_id"].astype(str).tolist()
    return ids or [str(project_id)]


def _write_parquet_atomic(df, output_path):
    tmp_path = output_path + ".tmp"
    df.to_parquet(tmp_path, index=False)
    os.replace(tmp_path, output_path)


def write_ql_table(df: pd.DataFrame, owner_id: str, week_str: str, level: str) -> None:
    """Dual write: Data_Tables/parquet/... and Data_Tables/csv/... with identical names."""
    filename = f"{owner_id}_{week_str}_ql-{level}"

    parquet_dir = os.path.join(cfg.QL_PARQUET_DIR_PATH, owner_id, week_str)
    os.makedirs(parquet_dir, exist_ok=True)
    _write_parquet_atomic(df, os.path.join(parquet_dir, filename + ".parquet"))

    csv_dir = os.path.join(cfg.QL_CSV_DIR_PATH, owner_id, week_str)
    os.makedirs(csv_dir, exist_ok=True)
    pu.save_df_to_filepath(df, os.path.join(csv_dir, filename + ".csv"))


def process_ql_item(project_id: str, reporting_week) -> str:
    """Compute and write every level for one queue item.

    Returns the ql_sync marker to record: "true" or "no_parquet". Raises on failure
    (the caller records "failed")."""
    week_str = pd.to_datetime(reporting_week, errors="coerce").strftime("%Y-%m-%d")

    base = pu.get_project_base(project_id, project_list_df)
    fallback_target = pu.get_project_target(project_id, project_list_df)

    results = runner.run_levels(
        project_id, week_str, base, fallback_target=fallback_target, levels=PER_ITEM_LEVELS
    )
    if results is None:
        return "no_parquet"

    for level in PER_ITEM_LEVELS:
        write_ql_table(results[level], project_id, week_str, level)

    # Level 6: union of every sibling segment that shares this item's base. The fact
    # derivation is per base, so a sibling on a different base cannot join this union -
    # logged and skipped (rare; revisit if a mixed-base project ever becomes real).
    siblings = sibling_project_ids(project_id)
    same_base = [pid for pid in siblings if pu.get_project_base(pid, project_list_df) == base]
    excluded = sorted(set(siblings) - set(same_base))
    if excluded:
        logger.warning(
            "ql-project for %s: sibling segment(s) %s excluded (different base than '%s')",
            project_id, excluded, base,
        )

    project_results = runner.run_levels(
        project_id,
        week_str,
        base,
        fallback_target=fallback_target,
        levels=("project",),
        input_globs=[runner.eval_glob(pid, week_str) for pid in same_base],
    )
    if project_results is not None:
        owner = mercury_id_of(project_id)
        write_ql_table(project_results["project"], owner, week_str, "project")

    return "true"


def ql_sync():
    total_items = transformation_queue.count(status="ql_sync_ready")

    print(f"[INFO] QL Sync Phase Started ({total_items} items)")
    logger.info(f"QL Sync Phase Started ({total_items} items)")

    success_count = 0

    for i in range(total_items):
        item = transformation_queue.pop(mode="ql_sync_ready")
        if not item:
            logger.warning("Queue empty before expected!")
            break
        item_id = item["item_id"]
        project_id = item["project_id"]
        reporting_week = item["data_week"]
        print(f"[{i+1}/{total_items}] QL ID {item_id}: {project_id} | {item['project_name']} // {reporting_week}")

        try:
            marker = process_ql_item(project_id, reporting_week)
        except Exception as e:
            logger.error(f"QL sync failed for item {item_id} ({project_id} {reporting_week}): {e}", exc_info=True)
            print(f"[ERROR] QL sync failed for item {item_id}: {e}")
            transformation_queue.mark_ql_sync(item_id, "failed")
            continue

        transformation_queue.mark_ql_sync(item_id, marker)
        if marker == "true":
            success_count += 1
        else:
            logger.warning(f"QL sync item {item_id} marked '{marker}' ({project_id} {reporting_week})")

    print(f"[INFO] QL Sync Phase Ended ({success_count}/{total_items} items synced)")
    logger.info(f"QL Sync Phase Ended ({success_count}/{total_items} items synced)")

    return success_count
