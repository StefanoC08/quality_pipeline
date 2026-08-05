import os
import glob
import importlib
import pandas as pd

import pipeline_lib.config as cfg
import pipeline_lib.pipeline_utils as pu

RAWDATA_BASE_DIR = cfg.RAWDATA_ROOT_PATH
OLAP_BASE_DIR = cfg.OLAP_EXPORT_DIR_PATH

import logging
logger = logging.getLogger(__name__)


# Legacy report-level keys (the DSL aggregation_levels keys, kept for config
# compatibility) -> new output filename tags. The smr-/dmp-/uqv2- names belonged to the
# retired SQL report set; the new table set is prefixed agg- to stay distinguishable.
LEGACY_LEVEL_TAGS = {
    "smr-workflow": "agg-workflow",
    "smr-rater-label": "agg-rater-label",
    "smr-job-label": "agg-job-label",
    "smr-error-contribution": "agg-error-contribution",
    "uqv2-quality-rater": "agg-rater",
    "uqv2-quality-rater-job": "agg-rater-job",
    "dmp-job-incorrect": "agg-job-incorrect",
}


def _output_tag(level: str) -> str:
    tag = LEGACY_LEVEL_TAGS.get(level)
    if tag:
        return tag
    return level if level.startswith("agg-") else f"agg-{level}"


def process_aggregate_item(item, project_metadata):
    """Handles a transformation_queue item for a project whose DSL module is 'AGGREGATE'.

    These projects have no granular data and never produce eval parquet. Instead, for each
    aggregation level declared in module_config.aggregation_levels, this glob-matches whatever
    source files currently exist in the project's weekly raw folder and hands the concatenation
    to the project's dedicated reshape module.

    Two output paths, decided by the level key:
      - When the level is one of cfg.QL_LEVELS ("label"/"job"/"contributor"/"objective"/
        "workflow"/"project"), the reshape module's output IS a real QL table: it is written
        via ql_sync.write_ql_table (dual parquet+CSV, owner_id=project_id) exactly like the
        DuckDB-derived levels, so it lands in the same ladder and is consumed unchanged
        downstream. An empty DataFrame for a QL level is skipped (logged), not written.
      - Any other level key keeps the legacy path: the reshape module's output is written
        directly as an OLAP CSV (agg-<level> naming) - bypassing DuckDB/eval entirely.

    Re-running with more source files present simply overwrites the output with an updated
    aggregate; there is no notion of a partially-complete transform for this module.
    """
    project_id = item["project_id"]
    data_week = pd.to_datetime(item["data_week"], errors="coerce")
    data_week_str = data_week.strftime("%Y-%m-%d")

    process_item_dict = {}

    project_config = project_metadata.get("project_config", {}) or {}
    module_config = project_config.get("module_config", {}) or {}
    aggregation_levels = module_config.get("aggregation_levels", {})
    sheet_name = module_config.get("sheet_name")

    if not aggregation_levels:
        logger.error(f"No aggregation_levels declared for AGGREGATE project {project_id}")
        process_item_dict["transform_info"] = {"transform_error": "aggregation_levels_missing_in_declaration"}
        return False, process_item_dict

    project_base = project_metadata.get("project_base", None)
    if not project_base:
        logger.error(f"Project base not defined for project {project_id}")
        process_item_dict["transform_info"] = {"transform_error": "project_base_not_defined"}
        return False, process_item_dict

    week_folder_info = pu.get_week_folder(data_week, project_id, RAWDATA_BASE_DIR)
    week_folder = week_folder_info["path"]
    if not week_folder or not os.path.isdir(week_folder):
        logger.error(f"Week folder not found for project {project_id} - week {data_week_str}")
        process_item_dict["transform_info"] = {"transform_error": "week_folder_not_found"}
        return False, process_item_dict

    try:
        # All per-project modules live in project_transformers (one folder, two
        # contracts): AGGREGATE reshape modules expose generate_report(), granular
        # ADHOC modules expose transform().
        module_name = pu.resolve_project_module("pipeline_lib.project_transformers", project_id)
        report_module = importlib.import_module(module_name)
    except ImportError as e:
        logger.error(f"Failed to load aggregate transformer for project '{project_id}': {e}")
        process_item_dict["transform_info"] = {"transform_error": f"aggregate_module_not_found: {e}"}
        return False, process_item_dict

    combined_by_pattern = {}

    def get_combined_df(file_pattern):
        if file_pattern not in combined_by_pattern:
            matches = sorted(glob.glob(os.path.join(week_folder, file_pattern)))
            daily_dfs = []
            for match in matches:
                try:
                    daily_dfs.append(pu.load_df_from_filepath(match, sheet_name=sheet_name))
                except Exception as e:
                    logger.warning(f"Could not load aggregate source file {match}: {e}")
            combined_by_pattern[file_pattern] = (
                pd.concat(daily_dfs, ignore_index=True) if daily_dfs else pd.DataFrame()
            )
        return combined_by_pattern[file_pattern]

    olap_folder = os.path.join(OLAP_BASE_DIR, project_id, data_week_str)
    os.makedirs(olap_folder, exist_ok=True)

    output_filenames = []

    try:
        for level, level_config in aggregation_levels.items():
            file_pattern = level_config.get("file_pattern")
            if not file_pattern:
                logger.error(f"Missing file_pattern for level '{level}' in project {project_id}")
                continue

            combined_df = get_combined_df(file_pattern)
            if combined_df.empty:
                logger.info(
                    f"No source files yet for level '{level}' (pattern {file_pattern}) - "
                    f"project {project_id}, week {data_week_str}"
                )
                continue

            report_df = report_module.generate_report(level, combined_df, data_week_str, project_metadata)

            if level in cfg.QL_LEVELS:
                if report_df is None or report_df.empty:
                    logger.info(
                        f"Empty QL level '{level}' produced for project {project_id}, "
                        f"week {data_week_str} - skipping"
                    )
                    continue
                # Lazy import: keeps ql_sync (and its own imports) out of the AGGREGATE
                # import path until a project actually produces a real QL-ladder table.
                from pipeline_lib.ql_sync import write_ql_table

                write_ql_table(report_df, project_id, data_week_str, level)
                output_filenames.append(f"{project_id}_{data_week_str}_ql-{level}")
                continue

            # Output naming: the old smr-/dmp-/uqv2- report names belong to the retired
            # SQL report set. Aggregate outputs carry the agg- prefix so the new table
            # set is clearly distinguishable (DSL aggregation_levels keys and the
            # generate_report contract keep the legacy level names unchanged).
            output_tag = _output_tag(level)
            report_name = f"{project_id}_{data_week_str}_{project_base}_{output_tag}.csv"
            report_path = os.path.join(olap_folder, report_name)
            pu.save_df_to_filepath(report_df, report_path)
            output_filenames.append(report_name)

    except Exception as e:
        logger.error(f"Error generating aggregate reports for project {project_id}: {e}")
        process_item_dict["transform_info"] = {"transform_error": f"{e}"}
        return False, process_item_dict

    if not output_filenames:
        logger.info(f"No aggregate reports produced yet for project {project_id} - week {data_week_str}")

    process_item_dict["transform_info"] = {
        "project_id": project_id,
        "project_name": project_metadata.get("project_name"),
    }
    process_item_dict["content_weeks"] = [data_week_str]
    process_item_dict["output_filenames"] = output_filenames

    return True, process_item_dict
