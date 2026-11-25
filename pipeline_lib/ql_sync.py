"""QL sync stage: materialise the 6-level quality ladder for every transformed item.

For each queue item with transform_status == "transformed" and ql_sync == "":
  levels 1-5 (label, job, contributor, objective, workflow) from the item's own
  (project, week) eval parquet; level 6 (project) recomputed from ALL currently
  available sibling segments (masterfile rows whose id stripped of the n<digit>
  suffix matches) - an idempotent overwrite that converges as segments arrive.

Every table is written twice: parquet (canonical, atomic tmp+replace) under
Data_Tables/parquet/ and CSV (utf-8-sig, Power BI-facing) under Data_Tables/csv/.

write_ql_table also injects `project_name` (and, for levels 1-5, `segment_name`) right
after the id column - resolved at QL time from the registry, never frozen into the eval
rows, so a masterfile rename or resegmentation is reflected on the next --ql run.
`project_name` prefers Mode's project registry cache table (objective_cache.
lookup_project_name); the masterfile's project_name column is only a fallback for as
long as that query is unvalidated. An owner missing from the masterfile (e.g. deprecated
after transform) still gets project_name from the Mode cache when possible; segment_name
has no such fallback (it only exists in the masterfile) and is NA with a warning.

Queue outcomes are honest (unlike the legacy olap marker, which marked synced even on a
failed glob): "true" only when every level was written, "failed" on any error (re-run
via reset_ql_sync), "no_parquet" when nothing matches the glob (e.g. AGGREGATE items,
which are also pre-marked "aggregate" at transform time).
"""
import os

import pandas as pd

import pipeline_lib.config as cfg
import pipeline_lib.lookups.market_resolution as market_resolution
import pipeline_lib.lookups.objective_cache as objective_cache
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

# Levels written per item from its own parquet; the mercury-grain levels ("project" and
# its label twin "project_label", cfg.QL_PROJECT_GRAIN_LEVELS) are handled separately
# below from the union of every sibling segment. Includes cfg.QL_SQL_ONLY_LEVELS (e.g.
# "stream") and the label ladder (cfg.QL_LABEL_LEVELS) - see config.py.
PER_ITEM_LEVELS = tuple(level for level in cfg.ALL_QL_LEVELS if level not in cfg.QL_PROJECT_GRAIN_LEVELS)


def mercury_id_of(project_id: str) -> str:
    """The mercury project id of a masterfile row (registry column). When the row is not
    in the masterfile (e.g. deprecated after transform) falls back to stripping the
    pipeline id's trailing '-<segment>' - same convention as objective_cache._mercury_of -
    so Mode-cache lookups (keyed by mercury id) still work for rows the registry no
    longer carries."""
    match = project_list_df[project_list_df["project_id"].astype(str) == str(project_id)]
    if not match.empty:
        return str(match.iloc[0]["mercury_project_id"])
    s = str(project_id)
    mercury, sep, segment = s.rpartition("-")
    return mercury if sep and segment.isdigit() else s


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


def _masterfile_row(id_column: str, owner_id: str):
    """The masterfile row for an owner id (project_id for levels 1-5, mercury_project_id
    for ql-project), or None when the owner isn't in the registry (e.g. deprecated after
    transform - load_project_info() always excludes Hidden/Deprecated rows)."""
    match = project_list_df[project_list_df[id_column].astype(str) == str(owner_id)]
    return None if match.empty else match.iloc[0]


def _resolve_project_name(mercury_id: str, masterfile_row) -> object:
    """project_name: Mode's project registry cache table (objective_cache.
    lookup_project_name) is authoritative; the masterfile's project_name column is only
    a transitional fallback while that query is unvalidated / the cache doesn't have the
    project yet. NA (not raised) when neither resolves."""
    name = objective_cache.lookup_project_name(mercury_id) if mercury_id else None
    if name:
        return name
    if masterfile_row is not None:
        fallback = masterfile_row.get("project_name")
        if pd.notna(fallback) and str(fallback).strip():
            return fallback
    return pd.NA


def level_tag(level: str) -> str:
    """File tag of a QL level: `ql-<level>` with underscores turned into hyphens, so the
    label ladder's `contributor_label` lands as `ql-contributor-label` (hyphenated like
    every other tag) rather than a mixed `ql-contributor_label`. The single source of
    truth for the filename convention documented in CLAUDE.md's output layout."""
    return "ql-" + level.replace("_", "-")


def ql_table_basename(owner_id: str, week_str: str, level: str) -> str:
    return f"{owner_id}_{week_str}_{level_tag(level)}"


def add_max_bill_column(df: pd.DataFrame, owner_id: str, level: str) -> pd.DataFrame:
    """Informational max_bill_id right after `market`, on pipeline-grain tables only (the
    mercury-grain ones span segments, and a frame without `market` has nothing to key on):
    (pipeline project, market) -> Falcon max-bill is 1:1, read from the CURRENT Falcon cache
    at write time - never frozen into the eval. An existing column is replaced. Shared by
    write_ql_table and utils/ql_backfill_max_bill.py."""
    if level in cfg.QL_PROJECT_GRAIN_LEVELS or "market" not in df.columns:
        return df
    if "max_bill_id" in df.columns:
        df = df.drop(columns=["max_bill_id"])
    df.insert(df.columns.get_loc("market") + 1, "max_bill_id",
              pd.array(market_resolution.max_bill_ids(owner_id, df["market"].tolist()), dtype="string"))
    return df


def write_ql_table(df: pd.DataFrame, owner_id: str, week_str: str, level: str, data_origin: str = "eval") -> None:
    """Dual write: Data_Tables/parquet/... and Data_Tables/csv/... with identical names.

    Also injects project_name (and, for every level except the mercury-grain ones in
    cfg.QL_PROJECT_GRAIN_LEVELS - "project"/"project_label" - segment_name) right after
    the id column - resolved at QL time from the registry/Mode cache, never frozen into
    the eval rows (see module docstring) - and, on pipeline-grain tables with a `market`
    column, an informational max_bill_id right after it (Falcon cache, QL time).

    `data_origin` (levels 1-6 only) is appended as the LAST column, after
    pipeline_metric: "eval" for the SQL/DuckDB derivation path (the default - the sole
    caller is process_ql_item, which never overrides it), "preaggregated" /
    "preaggregated_rollup" for the PREAGGREGATED engine's declared vs rolled-up levels
    (see preaggregated_engine.build_ladder). If the frame already carries the column
    (it shouldn't) it is overwritten, with a warning."""
    df = df.copy()
    if "data_origin" in df.columns:
        logger.warning(
            "write_ql_table: input frame for %s_%s_ql-%s already has a data_origin "
            "column - overwriting with '%s'", owner_id, week_str, level, data_origin,
        )
    df["data_origin"] = data_origin
    if level in cfg.QL_PROJECT_GRAIN_LEVELS:
        id_col = "mercury_project_id"
        row = _masterfile_row("mercury_project_id", owner_id)
        if row is None:
            logger.warning(
                "write_ql_table: mercury project %s not in masterfile registry - "
                "project_name falls back to the Mode cache only", owner_id,
            )
        extra_cols = {"project_name": _resolve_project_name(str(owner_id), row)}
    else:
        id_col = "pipeline_project_id"
        row = _masterfile_row("project_id", owner_id)
        mercury_id = mercury_id_of(owner_id)
        if row is None:
            logger.warning(
                "write_ql_table: owner %s not in masterfile registry - project_name "
                "falls back to the Mode cache only, segment_name is NA (masterfile-only "
                "field)", owner_id,
            )
            segment_name = pd.NA
        else:
            segment_name = row.get("pipeline_segment_name", pd.NA)
        extra_cols = {
            "project_name": _resolve_project_name(mercury_id, row),
            "segment_name": segment_name,
        }

    insert_at = df.columns.get_loc(id_col) + 1 if id_col in df.columns else 0
    for offset, (col, value) in enumerate(extra_cols.items()):
        df.insert(insert_at + offset, col, value)

    df = add_max_bill_column(df, owner_id, level)

    filename = ql_table_basename(owner_id, week_str, level)

    parquet_dir = os.path.join(cfg.QL_PARQUET_DIR_PATH, owner_id, week_str)
    os.makedirs(parquet_dir, exist_ok=True)
    _write_parquet_atomic(df, os.path.join(parquet_dir, filename + ".parquet"))

    csv_dir = os.path.join(cfg.QL_CSV_DIR_PATH, owner_id, week_str)
    os.makedirs(csv_dir, exist_ok=True)
    pu.save_df_to_filepath(df, os.path.join(csv_dir, filename + ".csv"))


def project_grain_objective_targets(project_id: str, segment_ids) -> dict | None:
    """DSL `objective_targets` for the cross-segment project grain: the union of every
    segment's per-market targets (normalised by market_resolution.normalize_objective_targets:
    {MARKET or "*": target 0-1}). On a market
    defined with different values by two segments, `project_id`'s own value wins, with
    a warning: ql-project is rewritten by every segment's item, so conflicting segment
    configs would make its target depend on which item ran last - keep them aligned."""
    own = market_resolution.normalize_objective_targets(
        pu.get_project_objective_targets(project_id, project_list_df)) or {}
    merged = {}
    for pid in segment_ids:
        if pid == project_id:
            continue
        for key, value in (market_resolution.normalize_objective_targets(
                pu.get_project_objective_targets(pid, project_list_df)) or {}).items():
            merged.setdefault(key, value)
    for key, value in own.items():
        if key in merged and merged[key] != value:
            logger.warning(
                "objective_targets: segments of %s disagree on '%s' (%s here vs %s in a "
                "sibling) - ql-project uses %s's value",
                mercury_id_of(project_id), key, value, merged[key], project_id,
            )
        merged[key] = value
    return merged or None


def process_ql_item(project_id: str, reporting_week) -> str:
    """Compute and write every level for one queue item.

    Returns the ql_sync marker to record: "true" or "no_parquet". Raises on failure
    (the caller records "failed")."""
    week_str = pd.to_datetime(reporting_week, errors="coerce").strftime("%Y-%m-%d")

    base = pu.get_project_base(project_id, project_list_df)
    fallback_target = pu.get_project_target(project_id, project_list_df)
    consensus_rule = pu.get_project_consensus_rule(project_id, project_list_df)
    agreement_unit = pu.get_project_agreement_unit(project_id, project_list_df)
    objective_targets = pu.get_project_objective_targets(project_id, project_list_df)

    results = runner.run_levels(
        project_id, week_str, base, fallback_target=fallback_target, levels=PER_ITEM_LEVELS,
        consensus_rule=consensus_rule, agreement_unit=agreement_unit,
        objective_targets=objective_targets,
    )
    if results is None:
        return "no_parquet"

    for level in PER_ITEM_LEVELS:
        write_ql_table(results[level], project_id, week_str, level)

    # Level 6: union of every sibling segment that shares this item's base. The fact
    # derivation is per base, so a sibling on a different base cannot join this union -
    # logged and skipped (rare; revisit if a mixed-base project ever becomes real).
    siblings = sibling_project_ids(project_id)
    same_base = [
        pid for pid in siblings
        if pu.get_project_base(pid, project_list_df) == base
        and pu.get_project_consensus_rule(pid, project_list_df) == consensus_rule
        and pu.get_project_agreement_unit(pid, project_list_df) == agreement_unit
    ]
    excluded = sorted(set(siblings) - set(same_base))
    if excluded:
        logger.warning(
            "ql-project for %s: sibling segment(s) %s excluded (different base, consensus_rule or agreement_unit than '%s'/'%s'/'%s')",
            project_id, excluded, base, consensus_rule, agreement_unit,
        )

    # "project" and its label-ladder twin "project_label" share the same cross-segment
    # union and the same mercury-id owner folder.
    project_results = runner.run_levels(
        project_id,
        week_str,
        base,
        fallback_target=fallback_target,
        levels=cfg.QL_PROJECT_GRAIN_LEVELS,
        input_globs=[runner.eval_glob(pid, week_str) for pid in same_base],
        consensus_rule=consensus_rule, agreement_unit=agreement_unit,
        objective_targets=project_grain_objective_targets(project_id, same_base),
        target_project_ids=same_base,
    )
    if project_results is not None:
        owner = mercury_id_of(project_id)
        for level in cfg.QL_PROJECT_GRAIN_LEVELS:
            write_ql_table(project_results[level], owner, week_str, level)

    return "true"


def _mark_ql_sync(item_id, value, project_id, reporting_week):
    """mark_ql_sync() with a queue-file write failure logged instead of escaping the
    ql_sync() loop: the item then simply keeps ql_sync="" and is retried next run."""
    try:
        transformation_queue.mark_ql_sync(item_id, value)
    except Exception:
        logger.exception(
            "Failed to record ql_sync='%s' for item %s (%s %s) in the transformation queue",
            value, item_id, project_id, reporting_week,
        )
        print(f"[ERROR] Failed to update the transformation queue for QL ID {item_id}")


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

        # Per-item fault isolation: any exception from the derivation marks THIS item
        # `failed` (full traceback in the shared log) and the loop continues - it never
        # escapes and kills the run, leaving the rest of the queue unsynced.
        try:
            marker = process_ql_item(project_id, reporting_week)
        except Exception as e:
            logger.exception(
                "QL sync failed for item %s (project %s '%s', week %s) - marking it failed "
                "and continuing with the next item",
                item_id, project_id, item.get("project_name"), reporting_week,
            )
            print(f"[ERROR] QL sync failed for item {item_id}: {type(e).__name__}: {e}")
            _mark_ql_sync(item_id, "failed", project_id, reporting_week)
            continue

        _mark_ql_sync(item_id, marker, project_id, reporting_week)
        if marker == "true":
            success_count += 1
        else:
            logger.warning(f"QL sync item {item_id} marked '{marker}' ({project_id} {reporting_week})")

    print(f"[INFO] QL Sync Phase Ended ({success_count}/{total_items} items synced)")
    logger.info(f"QL Sync Phase Ended ({success_count}/{total_items} items synced)")

    return success_count
