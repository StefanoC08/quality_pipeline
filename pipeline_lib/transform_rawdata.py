import os
import traceback
import json
import pandas as pd
import os
import glob

import pipeline_lib.pipeline_utils as pu
import pipeline_lib.config as cfg
import pipeline_lib.lookups.objective_cache as objective_cache
import pipeline_lib.rater_exclusion as rater_exclusion
from pipeline_lib.project_transformers.dispatcher import load_source_dataframe, process_dataframe
from pipeline_lib.queues import TransformationQueueManager
from pipeline_lib.preaggregated_engine import process_preaggregated_item

RAWDATA_BASE_DIR = cfg.RAWDATA_ROOT_PATH
EVAL_BASE_DIR = os.path.join(cfg.EVAL_PARQUET_DIR_PATH)


def write_parquet_atomic(df, output_path):
    """Write to a temp file then rename onto output_path, so concurrent readers
    (e.g. the QL DuckDB derivations reading the eval parquet) never observe a
    partially-written/truncated Parquet file."""
    tmp_path = output_path + ".tmp"
    df.to_parquet(tmp_path, index=False)
    os.replace(tmp_path, output_path)

# --- Setup queues
TRANSFORMATION_QUEUE_FILE = cfg.QUEUE_TRANSFORMATION_FILE_PATH
transformation_queue = TransformationQueueManager(TRANSFORMATION_QUEUE_FILE)

# --- Setup Project List
PROJECT_MASTERFILE = cfg.PROJECT_INFO_FILE_PATH
project_list_df = pu.load_project_info(PROJECT_MASTERFILE, active_only=False)

# --- Logger
import logging
logger = logging.getLogger(__name__)


# --- Ingestion report helpers
#
# Transformers are free to add any counter they like to their stats dict, so the report
# can't whitelist key names - it would silently hide the one counter that explains a
# failure (e.g. 'discarded_invalid_decision'). Instead every counter whose name marks it
# as a row-drop is picked up by prefix and folded into a full input->output funnel.
DROP_KEY_PREFIXES = ("skipped_", "discarded_", "rows_skipped_")

# Counters that describe the funnel itself rather than a drop reason - shown separately.
FUNNEL_KEYS = ("rows_before_transformation", "rows_initial", "rows_after_transformation", "rows_final")

# A single reason accounting for at least this share of the input is called out as dominant.
DOMINANT_DROP_PCT = 50.0
# Retention below this on a *successful* ingestion still deserves a warning.
LOW_RETENTION_WARN_PCT = 50.0

REPORT_WIDTH = 78

# Never "=" (or +, -, @): Excel's CSV import reads a cell starting with any of those as a
# formula regardless of quoting, and the report banner used to be the first thing in the
# ingestion_report field - breaking the queue CSV in Excel on every row. "#" is inert.
REPORT_BANNER_CHAR = "#"


def _as_count(value):
    """Return value as an int row-count, or None if it isn't a plain integer count."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        if isinstance(value, float) and (pd.isna(value) or value != int(value)):
            return None
        return int(value)
    except (TypeError, ValueError):
        return None


def _fmt_count(value):
    count = _as_count(value)
    return f"{count:,}" if count is not None else str(value)


def _fmt_pct(part, total):
    if not total:
        return "n/a"
    return f"{(part / total) * 100:.1f}%"


def _fmt_bytes(size):
    value = float(size)
    for unit in ("B", "KB", "MB", "GB"):
        if value < 1024 or unit == "GB":
            return f"{value:,.0f} {unit}" if unit == "B" else f"{value:,.1f} {unit}"
        value /= 1024


def _fmt_value(value, maxlen=280):
    rendered = value if isinstance(value, str) else json.dumps(value, default=str)
    rendered = " ".join(str(rendered).split())
    return rendered if len(rendered) <= maxlen else rendered[: maxlen - 3] + "..."


def _section(title):
    return f"\n--- {title} ".ljust(REPORT_WIDTH, "-") + "\n"


def _row_funnel(etl_log, fallback_row_count):
    """Reconstruct the row funnel from whatever counters the transformer emitted.

    Returns (rows_in, rows_out, drops, unaccounted). `unaccounted` is the number of rows
    that vanished without any counter claiming them - i.e. a filter in the transformer
    that drops rows silently. A negative value means the transform expanded rows
    (unpivoted multi-review data), which is expected for some modules."""
    rows_in = None
    for key in ("rows_before_transformation", "rows_initial"):
        rows_in = _as_count(etl_log.get(key))
        if rows_in is not None:
            break
    if rows_in is None:
        rows_in = _as_count(fallback_row_count)

    rows_out = None
    for key in ("rows_after_transformation", "rows_final"):
        rows_out = _as_count(etl_log.get(key))
        if rows_out is not None:
            break

    drops = {}
    for key, value in etl_log.items():
        if key.startswith(DROP_KEY_PREFIXES):
            count = _as_count(value)
            if count is not None:
                drops[key] = count

    unaccounted = None
    if rows_in is not None and rows_out is not None:
        unaccounted = rows_in - sum(drops.values()) - rows_out

    return rows_in, rows_out, drops, unaccounted


def _build_diagnosis(ingestion_result, transform_error, rows_in, rows_out, drops, unaccounted):
    """Turn the raw counters into actionable notes. Warnings fire on success too - a run
    that ingests 30% of its rows is a data problem even though nothing 'failed'."""
    notes = []

    if not ingestion_result and str(transform_error).startswith("reporting_week_not_found:"):
        notes.append(
            "(!!) The workbook contains no rows for the reporting week of its raw-data\n"
            "     folder. Replace/regenerate the export with the expected week, or move it\n"
            "     to the folder matching the source dates, then let the pipeline retry it."
        )
    elif not ingestion_result and transform_error == "no_preaggregated_output":
        notes.append(
            "(!!) None of the configured PREAGGREGATED source grains produced a table.\n"
            "     See PREAGGREGATED SOURCE FILES for the file pattern, files and rows\n"
            "     read, and whether the source was missing or the report was empty."
        )

    ranked = sorted(drops.items(), key=lambda kv: kv[1], reverse=True)
    top_reason, top_count = ranked[0] if ranked else (None, 0)

    all_unaudited = (
        rows_out == 0 and rows_in and drops.get("skipped_not_audited", 0) >= rows_in
    )
    not_audited_noted = bool(all_unaudited)

    if all_unaudited:
        notes.append(
            "(!!) The export contains NO audited rows: every job lacks an auditor id.\n"
            "     The IDs themselves are fine. Either no audits were run this week, or\n"
            "     the export was generated before the audit columns were populated -\n"
            "     ask the source to regenerate it once the audits are in."
        )
    elif rows_out == 0 and top_count and rows_in and top_count >= rows_in:
        notes.append(
            f"(!!) EVERY row was rejected by a single filter: '{top_reason}'.\n"
            f"     A filter that rejects 100% of the input almost always means the source\n"
            f"     schema or its value taxonomy changed upstream. Diff this file's columns\n"
            f"     and its distinct values against the last week that ingested cleanly -\n"
            f"     do not assume the transformer logic broke."
        )
    elif top_count and rows_in and (top_count / rows_in) * 100 >= DOMINANT_DROP_PCT:
        if top_reason == "skipped_not_audited":
            not_audited_noted = True
            notes.append(
                f"(i) Dominant drop reason: '{top_reason}' removed {top_count:,} rows\n"
                f"    ({_fmt_pct(top_count, rows_in)} of the input) - unaudited jobs, the\n"
                f"    expected attrition of an audit-based methodology, not a data error."
            )
        else:
            notes.append(
                f"(!!) Dominant drop reason: '{top_reason}' removed\n"
                f"     {top_count:,} rows ({_fmt_pct(top_count, rows_in)} of the input)."
            )

    if unaccounted is not None and unaccounted > 0:
        notes.append(
            f"(!) {unaccounted:,} rows were dropped without any counter claiming them - a\n"
            f"    filter in the transformer removes rows silently. Those rows are invisible\n"
            f"    to this report; add a stats counter to the module to expose them."
        )
    elif unaccounted is not None and unaccounted < 0:
        notes.append(
            f"(i) Output has {abs(unaccounted):,} more rows than the funnel accounts for - "
            f"expected when the module unpivots multi-review data."
        )

    if ingestion_result and rows_in and rows_out is not None:
        retention = (rows_out / rows_in) * 100
        if retention < LOW_RETENTION_WARN_PCT:
            notes.append(
                f"(!) Ingestion succeeded but only {retention:.1f}% of source rows survived.\n"
                f"    Confirm this attrition is expected (sampling / audited subset) and not\n"
                f"    a mapping gap quietly discarding valid data."
            )

    if drops.get("skipped_invalid_id"):
        notes.append(
            "(!) Rows were excluded for MALFORMED IDs (present but not a valid id). Check the\n"
            "    source export: Excel alters long numeric IDs (exponential notation like\n"
            "    6.15886E+13, rounding, trailing quotes). Those rows cannot be recovered -\n"
            "    the export must be regenerated."
        )
    if drops.get("skipped_invalid_rating_queue"):
        notes.append(
            f"(!) {drops['skipped_invalid_rating_queue']:,} source rows were excluded because "
            f"their rating queue metadata was incomplete.\n"
            f"    See TRANSFORMER STATS > invalid_rating_queue_details for the received values\n"
            f"    and the specific reason. No rating queue was inferred from other fields."
        )
    if drops.get("skipped_not_audited") and not not_audited_noted:
        notes.append(
            f"(i) {drops['skipped_not_audited']:,} rows are unaudited jobs (blank auditor id):\n"
            f"    expected attrition for an audit-based methodology, not a data error."
        )
    if drops.get("skipped_invalid_datetime"):
        notes.append("(!) Rows were excluded for unparseable dates - check the source date format.")
    if drops.get("skipped_invalid_json"):
        notes.append("(!) Rows were excluded for invalid JSON payloads.")

    if not ingestion_result and not notes:
        notes.append(
            f"(!!) Ingestion failed with '{transform_error}' but no row counter explains it.\n"
            f"     Check the pipeline log for the traceback."
        )

    return notes


def _format_exclusion(exclusion):
    """The RATER EXCLUSION FILE report section (see pipeline_lib/rater_exclusion.py)."""
    text = ""
    if exclusion.get("error"):
        return f"Error          : {exclusion['error']}\n"
    if not exclusion.get("files"):
        text += "Exclusion file : none provided for this week - no rater excluded\n"
    for info in exclusion.get("files", []):
        text += f"File           : {info.get('file')}" + (f" ({info['sheet']})" if info.get("sheet") else "") + "\n"
        text += f"  ID column    : {info.get('id_column')} - {info.get('id_column_reason')}\n"
        if info.get("role_column"):
            text += f"  Role column  : {info['role_column']} - {info.get('role_column_reason')}; excluding roles {info.get('excluded_roles')}\n"
        else:
            text += "  Role column  : none - every valid ID in the file is excluded\n"
        text += f"  Rows read    : {info.get('rows_read', 0):,}"
        if info.get("role_column"):
            text += f" | not excluded by role: {info.get('rows_dropped_by_role', 0):,} | blank role: {info.get('rows_blank_role', 0):,}"
        text += f" | blank ID: {info.get('rows_blank_id', 0):,}\n"
        if info.get("invalid_ids_in_dropped_rows"):
            text += f"  Invalid IDs in rows not excluded by role (ignored): {info['invalid_ids_in_dropped_rows']:,}\n"
        text += f"  IDs          : {info.get('ids_distinct', 0):,} distinct\n"
    if exclusion.get("files"):
        text += f"Excluded IDs   : {exclusion.get('ids_distinct', 0):,} distinct (all files)\n"
        text += (f"Rows excluded  : {exclusion.get('rows_excluded', 0):,} transformed rows "
                 f"({exclusion.get('raters_excluded', 0):,} raters found in this file)\n")
        found = exclusion.get("ids_excluded") or []
        if found:
            text += f"Excluded IDs found in the data ({exclusion.get('raters_excluded', len(found)):,}):\n"
            for start in range(0, len(found), 4):
                text += "  " + "  ".join(found[start:start + 4]) + "\n"
            if exclusion.get("raters_excluded", 0) > len(found):
                text += f"  ... and {exclusion['raters_excluded'] - len(found):,} more\n"
        missing = exclusion.get("ids_not_found_count", len(exclusion.get("ids_not_found") or []))
        if missing:
            shown = exclusion.get("ids_not_found") or []
            text += f"Not found      : {missing:,} ID(s) - {', '.join(shown)}" + (" ..." if missing > len(shown) else "") + "\n"
    for warning in exclusion.get("warnings", []):
        text += f"Warning        : {warning}\n"
    return text


def _format_preaggregated_grains(grains, rawfile):
    """The PREAGGREGATED SOURCE FILES report section: per declared grain, the files the
    engine actually read. A PREAGGREGATED item re-globs its week folder, so the queue
    item's own file (the report's `File`) only TRIGGERED the run - with
    file_select="latest" it is usually not even read."""
    text = ""
    read_anywhere = set()
    for level, info in grains.items():
        info = info or {}
        select = info.get("file_select") or "all (concatenated)"
        text += f"{level}\n"
        text += f"  Pattern      : {info.get('file_pattern')}  [select: {select}]\n"
        files = info.get("files_read") or []
        read_anywhere.update(files)
        if files:
            for name in files:
                text += f"  File read    : {name}\n"
        else:
            text += "  File read    : none\n"
        text += f"  Rows read    : {_fmt_count(info.get('rows_read', 'unknown'))}"
        if info.get("rows_out") is not None:
            text += f" | rows out: {_fmt_count(info['rows_out'])}"
        text += f" | result: {info.get('result', 'unknown')}\n"
        if info.get("error"):
            text += f"  Error        : {_fmt_value(info['error'])}\n"
    if rawfile not in read_anywhere:
        text += (f"(i) The triggering file {rawfile} was not read by any grain: the\n"
                 f"    tables above come from the files listed, not from it.\n")
    return text


def _exclusion_summary(exclusion):
    """One-line answer to "was a rater exclusion list provided?" for the report header."""
    if exclusion is None:
        return "not checked (the item failed before the exclusion step)"
    if exclusion.get("error"):
        return "provided but INVALID - week not ingested"
    files = [f.get("file") for f in exclusion.get("files", [])]
    if not files:
        return "none provided"
    return (f"provided ({', '.join(files)}) - {exclusion.get('ids_distinct', 0):,} IDs, "
            f"{exclusion.get('raters_excluded', 0):,} found and excluded")


def _exclusion_notes(exclusion):
    if not exclusion:
        return []
    notes = []
    if exclusion.get("error"):
        notes.append(
            "(!!) The week's rater exclusion file can't be trusted, so the week was NOT\n"
            "     ingested (ingesting it would put the excluded raters back into the\n"
            "     metrics). Fix or replace the _exclusion file - the week is re-processed\n"
            "     automatically once it changes."
        )
        return notes
    for warning in exclusion.get("warnings", []):
        notes.append(f"(!) Rater exclusion: {warning}")
    missing = exclusion.get("ids_not_found_count", 0)
    if missing:
        notes.append(
            f"(i) {missing:,} excluded ID(s) never appear in this file: a typo in the exclusion\n"
            f"    file, or simply raters with no audited work in it."
        )
    return notes


def _win_long_path(path):
    """Extended-length prefix for paths over the Windows MAX_PATH limit (260). Raw files
    with long export names (Halo hash-named CSVs) push the `<name>_po-resolution_<ts>.jsonl`
    sidecar past it, and open() then fails with FileNotFoundError."""
    if os.name != "nt":
        return path
    abs_path = os.path.abspath(path)
    if len(abs_path) < 248 or abs_path.startswith("\\\\?\\"):
        return path
    return "\\\\?\\" + abs_path


# --- Generate report/log info
def generate_report(folder, rawfile, ingestion_result, project_id, data_week, project_metadata, log,
                    source_info=None, output_filenames=None, content_weeks=None):
    logger.info(f"Generating report for file: {rawfile} | Project: {project_id} | WE: {data_week}")

    # Computed early - shared by both files this function writes (the .txt report and,
    # when present, the .jsonl objective-resolution detail) so their names stay in sync.
    timestamp_file = pd.to_datetime("now", utc=True).strftime("%Y%m%d%H%M%S")
    rawfilename = rawfile.rsplit(".", 1)[0]

    log = log or {}
    source_info = source_info or {}
    etl_log = log.get("etl", {}) or {}
    project_config = project_metadata.get("project_config", {}) or {}

    transform_error = log.get("transform_error", "None")
    rows_in, rows_out, drops, unaccounted = _row_funnel(etl_log, log.get("row_count"))

    timestamp_report = pd.to_datetime("now", utc=True).strftime("%Y-%m-%d %H:%M:%S %Z")
    status = "SUCCESS" if ingestion_result else "FAILED"

    text = REPORT_BANNER_CHAR * REPORT_WIDTH + "\n"
    text += f"INGESTION REPORT - {status}\n"
    text += REPORT_BANNER_CHAR * REPORT_WIDTH + "\n"
    text += f"File           : {rawfile}\n"
    text += f"Project        : {project_id} - {project_metadata.get('project_name', 'unknown')}\n"
    text += f"Reporting week : {data_week}\n"
    text += f"Generated      : {timestamp_report}\n"

    # --- Source ---
    # File mtime and shape are the cheapest schema-drift signal available: a column count
    # that moved since last week, or an mtime long after the export, both point upstream.
    text += _section("SOURCE FILE")
    raw_path = os.path.join(folder, rawfile)
    try:
        stat = os.stat(raw_path)
        text += f"Size           : {_fmt_bytes(stat.st_size)}\n"
        text += f"Last modified  : {pd.to_datetime(stat.st_mtime, unit='s').strftime('%Y-%m-%d %H:%M:%S')} (local)\n"
    except OSError as e:
        text += f"Size           : unavailable ({e.strerror})\n"
    if source_info.get("rows") is not None:
        text += f"Shape as read  : {_fmt_count(source_info['rows'])} rows x {source_info.get('columns', '?')} columns\n"
    text += f"Folder         : {folder}\n"

    # --- Config ---
    text += _section("CONFIGURATION")
    text += f"Module         : {project_config.get('module', 'unknown')}"
    if etl_log.get("etl_module"):
        text += f"  (transformer: {etl_log['etl_module']})"
    text += "\n"
    text += f"Dataset type   : {project_config.get('dataset_type', 'unknown')}"
    if project_config.get("dataset_type") == "ANY":
        text += "   <- header validation disabled for this project"
    text += "\n"
    text += f"Base           : {project_metadata.get('project_base', 'unknown')}\n"
    text += f"Methodology    : {project_metadata.get('project_methodology', 'unknown')}\n"
    if log.get("deduplicated_by_item"):
        text += f"Exclusion file : see the report of item {log['deduplicated_by_item']}\n"
    else:
        text += f"Exclusion file : {_exclusion_summary(log.get('rater_exclusion'))}\n"

    # --- Result ---
    text += _section("RESULT")
    text += f"Status         : {status}\n"
    text += f"Transform error: {transform_error}\n"
    text += f"Rows read      : {_fmt_count(log.get('row_count', 'unknown'))}\n"
    text += f"Rows in        : {_fmt_count(rows_in) if rows_in is not None else 'unknown'}\n"
    text += f"Rows out       : {_fmt_count(rows_out) if rows_out is not None else 'unknown'}\n"
    if rows_in and rows_out is not None:
        text += f"Retained       : {_fmt_pct(rows_out, rows_in)}  ({rows_in - rows_out:,} rows dropped)\n"

    # --- Attrition funnel ---
    if drops or unaccounted:
        text += _section("ROW ATTRITION (largest first)")
        ranked = sorted(drops.items(), key=lambda kv: kv[1], reverse=True)
        if unaccounted:
            ranked.append(("(unaccounted - silent filters)", unaccounted))
        for reason, count in ranked:
            marker = ""
            if rows_in and count > 0 and (count / rows_in) * 100 >= DOMINANT_DROP_PCT:
                marker = "  <-- DOMINANT"
            text += f"  {reason:<36} {count:>10,}  {_fmt_pct(count, rows_in) if rows_in else 'n/a':>7}{marker}\n"

    # --- Every remaining transformer stat, verbatim ---
    # objective_resolution_detail is reported separately (own .jsonl file, see below) -
    # it's unbounded (one entry per distinct rater/queue) and would either blow past
    # _fmt_value's 280-char truncation here or, unbounded, bloat this narrative report
    # into the kind of oversized field that used to break the queue CSV when opened in
    # Excel - the reason it, and this whole report, are files on disk and not CSV columns.
    # Deduplicated PREAGGREGATED item (see transform_enqueued_items): nothing was read or
    # written for it - say which item of the same run did the work.
    if log.get("deduplicated_by_item"):
        text += _section("NOT RE-PROCESSED")
        text += (f"Project-week {project_id} / {data_week} was already processed in this run\n"
                 f"by queue item {log['deduplicated_by_item']} (file {log.get('deduplicated_by_file')}).\n"
                 f"A PREAGGREGATED item re-reads the whole week folder, so processing this\n"
                 f"item again would only rewrite the same QL tables - see that item's report.\n")

    # PREAGGREGATED: the files each grain actually read (own section - it used to be a
    # truncated one-liner under TRANSFORMER STATS).
    if etl_log.get("preaggregated_grains"):
        text += _section("PREAGGREGATED SOURCE FILES")
        text += _format_preaggregated_grains(etl_log["preaggregated_grains"], rawfile)

    shown = set(FUNNEL_KEYS) | set(drops) | {"etl_module", "objective_resolution_detail", "preaggregated_grains"}
    remaining = {k: v for k, v in etl_log.items() if k not in shown}
    if remaining:
        text += _section("TRANSFORMER STATS")
        for key in sorted(remaining):
            text += f"  {key:<32} : {_fmt_value(remaining[key])}\n"

    # --- Objective resolution detail (one entry per distinct rater/queue) ---
    # Kept out of `text` on purpose: written as its own .jsonl file next to the raw
    # file/report (see the bottom of this function), never folded into the narrative
    # report or a queue CSV column - both routes broke Excel once this got large.
    resolution_detail = etl_log.get("objective_resolution_detail")
    resolution_filename = f"{rawfilename}_po-resolution_{timestamp_file}.jsonl"
    if resolution_detail:
        text += _section("OBJECTIVE RESOLUTION DETAIL")
        text += f"{len(resolution_detail)} entries - see {resolution_filename} in this folder\n"

    exclusion = log.get("rater_exclusion")
    if exclusion:
        text += _section("RATER EXCLUSION FILE")
        text += _format_exclusion(exclusion)

    for stage in ("pre_process", "post_process"):
        if log.get(stage):
            text += _section(stage.upper().replace("_", "-"))
            for key, value in log[stage].items():
                text += f"  {key:<32} : {_fmt_value(value)}\n"

    # --- Outputs ---
    if output_filenames or content_weeks:
        text += _section("OUTPUT")
        for content_week in content_weeks or []:
            text += f"Content week   : {content_week}\n"
        for name in output_filenames or []:
            text += f"Written        : {name}\n"

    # --- Diagnosis ---
    notes = _build_diagnosis(ingestion_result, transform_error, rows_in, rows_out, drops, unaccounted)
    notes += _exclusion_notes(exclusion)
    if notes:
        text += _section("DIAGNOSIS")
        text += "\n".join(notes) + "\n"

    # remove older reports for the same rawfilename
    pattern = os.path.join(folder, f"{rawfilename}_report_*.txt")
    for old_report in glob.glob(pattern):
        try:
            os.remove(old_report)
            logger.info(f"Removed old report: {old_report}")
        except Exception as e:
            logger.warning(f"Could not remove old report {old_report}: {e}")

    report_file_path = _win_long_path(os.path.join(folder, f"{rawfilename}_report_{timestamp_file}.txt"))

    with open(report_file_path, "w") as report_file:
        report_file.write(str(text))

    if resolution_detail:
        # remove older PO-resolution files for the same rawfilename
        resolution_pattern = os.path.join(folder, f"{rawfilename}_po-resolution_*.jsonl")
        for old_resolution_file in glob.glob(resolution_pattern):
            try:
                os.remove(old_resolution_file)
                logger.info(f"Removed old PO-resolution file: {old_resolution_file}")
            except Exception as e:
                logger.warning(f"Could not remove old PO-resolution file {old_resolution_file}: {e}")

        resolution_file_path = _win_long_path(os.path.join(folder, resolution_filename))
        with open(resolution_file_path, "w", encoding="utf-8") as resolution_file:
            for entry in resolution_detail:
                resolution_file.write(json.dumps(entry, default=str) + "\n")

    return text


# --- Objective freezing (project-objective-plan.md §3.1 / §4.3)
def apply_objective_mapping(eval_df, project_id, project_config):
    """Freeze the project-objective mapping into the eval rows at transform time.

    Resolution goes through the ObjectiveResolver black box - input (project, rater,
    queue name), waterfall queue -> single-objective -> contributor -> UNMAPPED - so a
    row's queue_name participates when present. Unresolved rows land in the first-class
    UNMAPPED bucket, never dropped. `market` is derived from the frozen objective via
    the per-objective market mapping (cache B), keyed by project_objective_id. With no
    cache on disk every row gets UNMAPPED - the coverage gap stays measurable downstream.

    Returns a stats dict for the ingestion report, including a count per resolution
    rule (objective_rule_<rule>). Mutates eval_df in place.
    """
    # Optional segment-level filter on the candidate objectives (DSL `objective_scope`,
    # see ObjectiveResolver) - an invalid value raises and fails the item.
    resolver = objective_cache.get_resolver(project_id, (project_config or {}).get("objective_scope"))

    rater_series = eval_df["rater_id"] if "rater_id" in eval_df.columns else pd.Series(pd.NA, index=eval_df.index)
    queue_series = eval_df["rating_queue_name"] if "rating_queue_name" in eval_df.columns else pd.Series(pd.NA, index=eval_df.index)

    keys = list(zip(rater_series.tolist(), queue_series.tolist()))
    resolved = {key: resolver.resolve(*key) for key in set(keys)}

    ids, names, rules = zip(*(resolved[key] for key in keys)) if keys else ((), (), ())
    eval_df["project_objective_id"] = pd.array(ids, dtype="string")
    eval_df["project_objective_name"] = pd.array(names, dtype="string")

    objective_to_market = objective_cache.lookup_market_objectives(project_id)  # {obj_id: market}
    eval_df["market"] = eval_df["project_objective_id"].map(objective_to_market).astype("string")

    # Roster override: workflow_map projects ship a per-rater market with the raw data
    # (the dispatcher writes it into audit_queue_name). That value is ground truth and
    # OVERRIDES the cache-derived market; market_overridden flags where it happened.
    module_config = (project_config or {}).get("module_config", {}) or {}
    eval_df["market_overridden"] = False
    if module_config.get("workflow_map") and "audit_queue_name" in eval_df.columns:
        roster_market = eval_df["audit_queue_name"].astype("string").str.strip().str.upper()
        overridden = roster_market.notna() & (roster_market != "") & (roster_market != "UNMAPPED")
        eval_df.loc[overridden, "market"] = roster_market[overridden]
        eval_df["market_overridden"] = overridden.fillna(False)
    eval_df["market_overridden"] = eval_df["market_overridden"].astype("boolean")

    unmapped = int((eval_df["project_objective_id"] == objective_cache.UNMAPPED).sum())
    stats = {
        "objective_mapped_rows": int(len(eval_df) - unmapped),
        "objective_unmapped_rows": unmapped,
    }
    # Transparency: how many rows each waterfall rule decided.
    rule_counts = pd.Series(rules).value_counts() if rules else pd.Series(dtype=int)
    for rule, count in rule_counts.items():
        stats[f"objective_rule_{rule}"] = int(count)

    # Traceability: one entry per distinct (rater, queue) combination actually resolved
    # in this run - not per row, since resolved is already deduplicated on that key.
    # Shared with the PREAGGREGATED path (preaggregated_engine.py, via
    # ObjectiveResolver.start_recording()/stop_recording()) so both paths produce the
    # exact same *_po-resolution_<ts>.jsonl shape - see objective_cache.build_resolution_detail.
    resolution_detail = objective_cache.build_resolution_detail(resolver, resolved)
    if resolution_detail:
        stats["objective_resolution_detail"] = resolution_detail

    overridden_rows = int(eval_df["market_overridden"].sum())
    if overridden_rows:
        stats["market_overridden_rows"] = overridden_rows

    # §4.1 cross-consistency check (log-only): for workflow_map projects the dispatcher
    # wrote the market into the workflow column (now audit_queue_name in the eval
    # schema), so resolution via contributor and via B (market -> objective) can
    # disagree - the kind of error that otherwise surfaces as wrong dashboard numbers
    # weeks later.
    module_config = (project_config or {}).get("module_config", {}) or {}
    market_to_objective = objective_cache.market_to_objective_map(project_id)
    if market_to_objective and module_config.get("workflow_map"):
        wf_objective = (
            eval_df["audit_queue_name"].astype("string").str.strip().str.upper()
            .map(market_to_objective)
        )
        comparable = wf_objective.notna() & (eval_df["project_objective_id"] != objective_cache.UNMAPPED)
        conflicts = int((comparable & (wf_objective != eval_df["project_objective_id"])).sum())
        if conflicts:
            logger.warning(
                "Objective mapping conflict for project %s: %d/%d rows resolve to a different "
                "objective via contributor (cache A) than via market (cache B)",
                project_id, conflicts, int(comparable.sum()),
            )
            stats["objective_ab_conflict_rows"] = conflicts

    return stats


def _record_exclusion(transformed_dict, exclusions, exclusion_stats):
    """Fold a rater-exclusion pass into the transformer's stats so the ingestion report
    shows it: `skipped_excluded_rater` joins the attrition funnel (matched by prefix),
    the module's own output counter is lowered by the same amount so the funnel still
    balances, and the file details go to their own report section."""
    transformed_dict = dict(transformed_dict or {})
    etl = transformed_dict.get("etl")
    if not isinstance(etl, dict):
        etl = {}
    etl = dict(etl)
    dropped = exclusion_stats["rows_excluded"]
    if exclusions.ids:
        etl["skipped_excluded_rater"] = dropped
        for key in ("rows_after_transformation", "rows_final"):
            count = _as_count(etl.get(key))
            if count is not None:
                etl[key] = max(count - dropped, 0)
    transformed_dict["etl"] = etl
    transformed_dict["rater_exclusion"] = exclusions.report() | {
        "rows_excluded": dropped,
        "raters_excluded": exclusion_stats["raters_excluded"],
        # Capped: transform_info lands in the queue CSV.
        "ids_excluded": exclusion_stats["ids_excluded"][:rater_exclusion.IDS_SHOWN],
        "ids_not_found_count": len(exclusion_stats["ids_not_found"]),
        "ids_not_found": exclusion_stats["ids_not_found"][:rater_exclusion.IDS_SHOWN],
    }
    return transformed_dict


def _record_min_instances(transformed_dict, min_instances, dropped_rows, jobs_dropped):
    """Fold a min-instances-per-job pass into the transformer's stats, mirroring
    _record_exclusion: `skipped_below_min_instances` joins the attrition funnel
    (matched by prefix) and the module's own output counters are lowered by the
    same amount so the funnel still balances. Always recorded when the filter is
    active, so the report states it ran even when nothing was dropped."""
    transformed_dict = dict(transformed_dict or {})
    etl = transformed_dict.get("etl")
    if not isinstance(etl, dict):
        etl = {}
    etl = dict(etl)
    etl["min_instances_per_job"] = min_instances
    etl["jobs_below_min_instances"] = jobs_dropped
    etl["skipped_below_min_instances"] = dropped_rows
    if dropped_rows:
        for key in ("rows_after_transformation", "rows_final"):
            count = _as_count(etl.get(key))
            if count is not None:
                etl[key] = max(count - dropped_rows, 0)
    transformed_dict["etl"] = etl
    return transformed_dict


# --- Process file by selecting the proper transformer and saves it to an output path as transformed
def process_file(raw_file_path, project_metadata, data_week):
    logger.debug(f"Processing file path: {raw_file_path}")

    project_id = project_metadata.get("project_id", None)

    # Get filename from path
    raw_filename = os.path.basename(raw_file_path)

    process_file_dict = {}
    
    try:
        df = load_source_dataframe(raw_file_path, project_metadata)

        # Recorded up-front so the ingest report can show the shape as read even when the
        # run fails later - a column count that moved since last week is a schema-drift signal.
        process_file_dict["source_info"] = {"rows": len(df), "columns": len(df.columns)}

        if df.empty:
            logger.warning(f"Empty Rawfile: {raw_file_path}")
            process_file_dict["transform_info"] = {"transform_error": "empty_source_file"}
            return False, process_file_dict

        logger.debug(f"Processing file: {raw_file_path}")
        #print(f"Processing file: {raw_file_path} - Json: {metadata_str} - Output: {output_path}")

        # Determine module to use
        project_config = project_metadata.get("project_config", {})
        
        project_base = project_metadata.get("project_base", None)
        base_code = project_base.upper()[0] if isinstance(project_base, str) and project_base in list(cfg.BASE_CODE_MAP.values()) else None
        if not project_base or not base_code:
            logger.error(f"Project base not defined for project {project_id}")
            process_file_dict["transform_info"] = {"transform_error": "project_base_not_defined"}
            return False, process_file_dict
        
        dataset_type = project_config.get("dataset_type", None)
        module = project_config.get("module",None)
        if not dataset_type:
            logger.error(f"Dataset type missing in declaration")
            process_file_dict["transform_info"] = {"transform_error": "dataset_type_missing_in_declaration"}
            return False, process_file_dict
        if not module:
            logger.error(f"Module missing in declaration")
            process_file_dict["transform_info"] = {"transform_error": "module_missing_in_declaration"}
            return False, process_file_dict
        

        project_config['module_config']['reporting_week'] = pd.to_datetime(data_week, errors="coerce").strftime("%Y-%m-%d") # Add reporting week for dataset with no job date
        # Most transformers receive the generic Excel selection; ADHOC modules may expose a
        # load_source hook when they need a project-specific sheet. The path is still provided
        # for modules that need sibling files in earlier week folders.
        project_config['module_config']['raw_file_path'] = raw_file_path

        # Weekly rater exclusion file (FOB-551) - loaded before the transform so a broken
        # file fails fast; applied to the transformer output below.
        try:
            exclusions = rater_exclusion.load_week_exclusions(os.path.dirname(raw_file_path), project_config)
        except rater_exclusion.ExclusionFileError as e:
            logger.error(f"Invalid rater exclusion file for {raw_file_path}: {e.message}")
            process_file_dict["transform_info"] = {
                "transform_error": e.code,
                "rater_exclusion": {"error": e.message},
            }
            return False, process_file_dict

        # Check for roster file
        if project_config['module_config'].get('workflow_map', False):
            roster_file_name = project_config['module_config']['workflow_map']
            dir_path = os.path.dirname(raw_file_path)
            roster_file_path = os.path.join(dir_path, roster_file_name)
            if os.path.exists(roster_file_path):
                roster_dict = pu.load_roster_list(roster_file_path)
                project_config['module_config']['workflow_map_list'] = roster_dict
                logger.debug(f"Workflow file map found and loaded: {roster_file_path}")
        
        # Check for email map file
        if project_config['module_config'].get('email_srt_map', False):
            email_srt_file_name = project_config['module_config']['email_srt_map']
            dir_path = os.path.dirname(raw_file_path)
            email_srt_file_path = os.path.join(dir_path, email_srt_file_name)
            if os.path.exists(email_srt_file_path):
                email_srt_dict = pu.load_email_list(email_srt_file_path)
                project_config['module_config']['email_srt_map_list'] = email_srt_dict
                logger.debug(f"Email SRT file map found and loaded: {email_srt_file_path}")


        ### PROCESS DATAFRAME ###
        df_transformed, transformed_dict = process_dataframe(df, project_metadata)

        # Always recorded, so the report states whether an exclusion file was provided.
        df_transformed, exclusion_stats = rater_exclusion.apply_exclusions(df_transformed, exclusions)
        transformed_dict = _record_exclusion(transformed_dict, exclusions, exclusion_stats)
        if exclusions.ids and df_transformed is not None and df_transformed.empty and exclusion_stats["rows_excluded"]:
            logger.warning(f"Every row of {raw_file_path} belongs to an excluded rater")
            process_file_dict["transform_info"] = {"transform_error": "all_rows_excluded"} | transformed_dict
            return False, process_file_dict

        # Minimum instances per job (optional top-level DSL key `min_instances_per_job`,
        # integer >= 1): drops every job rated by fewer than N distinct raters. Meant for
        # multireview sources that receive stray instances of old jobs long after their
        # week-ending — the lone instance can never form a consensus (it scores zero at QL
        # time anyway) but would still inflate jobs_distinct and the volume counters.
        # Applied AFTER the rater exclusion on purpose: a job left with one instance
        # because its other rater was an excluded trainee is dropped too.
        min_instances = project_config.get("min_instances_per_job")
        if min_instances is not None:
            if isinstance(min_instances, bool) or not isinstance(min_instances, int) or min_instances < 1:
                # A filter the config asks for but can't run must fail the item: silently
                # ignoring it would put the unwanted jobs back in (same stance as a broken
                # rater exclusion file).
                logger.error(
                    f"Invalid min_instances_per_job {min_instances!r} for project {project_id} "
                    f"(expected an integer >= 1)"
                )
                process_file_dict["transform_info"] = \
                    {"transform_error": "invalid_min_instances_per_job"} | (transformed_dict or {})
                return False, process_file_dict
            if min_instances > 1 and df_transformed is not None and not df_transformed.empty:
                missing_cols = [c for c in ("job_id", "rater_id") if c not in df_transformed.columns]
                if missing_cols:
                    logger.error(
                        f"min_instances_per_job needs column(s) {missing_cols} absent from the "
                        f"transformer output for {raw_file_path}"
                    )
                    process_file_dict["transform_info"] = \
                        {"transform_error": "min_instances_columns_missing"} | (transformed_dict or {})
                    return False, process_file_dict
                instances_per_job = df_transformed.groupby("job_id")["rater_id"].nunique()
                low_jobs = instances_per_job.index[instances_per_job < min_instances]
                mask_low = df_transformed["job_id"].isin(low_jobs)
                dropped_rows = int(mask_low.sum())
                if dropped_rows:
                    df_transformed = df_transformed.loc[~mask_low].copy()
                transformed_dict = _record_min_instances(
                    transformed_dict, min_instances, dropped_rows, int(len(low_jobs))
                )
                if df_transformed.empty and dropped_rows:
                    logger.warning(
                        f"Every job of {raw_file_path} has fewer than {min_instances} instances"
                    )
                    process_file_dict["transform_info"] = \
                        {"transform_error": "all_jobs_below_min_instances"} | transformed_dict
                    return False, process_file_dict

        process_file_dict["transform_info"] = {"project_id": project_metadata["project_id"], "project_name": project_metadata["project_name"]} | transformed_dict

        if df_transformed is None or df_transformed.empty:
            logger.warning(f"Empty Transformed Dataframe: {raw_file_path}")
            # Prefer the module's own reason (e.g. no_audited_rows, df_empty_after_filtering)
            # over the generic marker, so the queue row is readable without the report.
            module_error = (transformed_dict.get("etl") or {}).get("transform_error") \
                if isinstance(transformed_dict, dict) else None
            process_file_dict["transform_info"] = {"transform_error": module_error or "empty_output_file"} | transformed_dict
            return False, process_file_dict
        
        logger.debug(f"Done processing dataframe.")
        #print(f"\nTransformer DICT READ::{transformed_dict}")

        data_week = pd.to_datetime(data_week, errors="coerce")
        df_transformed.insert(0, "reporting_week", data_week)
        df_transformed.insert(0, "project_id", project_id)

        name_label = pu.clean_filename(raw_filename)
        data_week_str = data_week.strftime("%Y-%m-%d")

        # Transform dataframe to the eval table schema
        if df_transformed is not None and not df_transformed.empty:
            eval_df = pu.convert_to_eval(
                df_transformed.copy(),
                project_base=project_base,
                project_methodology=project_metadata.get("project_methodology", None),
                project_metric=project_metadata.get("project_metric", None),
                project_target=project_metadata.get("project_target", None),
                mercury_project_id=project_metadata.get("mercury_project_id", None),
                segment=project_metadata.get("pipeline_segment", None),
            )

            # Freeze objective/market into the eval rows (mapping is read once, at
            # transform time - reprocessing the past requires an explicit backfill).
            objective_stats = apply_objective_mapping(eval_df, project_id, project_config)
            if isinstance(process_file_dict["transform_info"].get("etl"), dict):
                process_file_dict["transform_info"]["etl"].update(objective_stats)


        # Generate output paths (eval only - the legacy Data_Transformed output was retired
        # with the old report layer)
        eval_output_folder = os.path.join(EVAL_BASE_DIR, project_id, data_week_str)
        os.makedirs(eval_output_folder, exist_ok=True)

        eval_filenames = []
        content_weeks_list = []

        unique_content_weeks = df_transformed['content_week'].unique().tolist()
        if len(unique_content_weeks) == 0:
            process_file_dict["transform_info"] = {"transform_error": "content_weeks_list_empty" } | transformed_dict
            return False, process_file_dict

        for content_week in unique_content_weeks:
            content_weeks_list.append(content_week)
            cw_str = pd.to_datetime(content_week, errors="coerce").strftime("%Y%m%d")

            eval_output_name = f"{project_id}_{data_week_str}_{name_label}_{cw_str}_ql-eval.parquet"
            eval_filenames.append(eval_output_name)
            mask_eval = eval_df["content_week"] == content_week
            eval_df_cw = eval_df.loc[mask_eval]
            write_parquet_atomic(eval_df_cw, os.path.join(eval_output_folder, eval_output_name))

        process_file_dict["output_filenames"]   = eval_filenames
        process_file_dict["content_weeks"]      = content_weeks_list
        return True, process_file_dict

    except Exception as e:
        logger.error(f"Error transforming {raw_file_path}: {e} - Traceback: {traceback.format_exc()}")
        print(f"Error transforming {raw_file_path}: {e} - Traceback: {traceback.format_exc()}")
        #print(traceback.format_exc())
        return False, {"transform_info": {"transform_error": f"{e}"}}
    

# Process enqueued item to trasform

def process_item(item):
    project_id = item["project_id"]
    data_week = pd.to_datetime(item["data_week"], errors="coerce")
    raw_filename = item["filename"]

    project_metadata = pu.get_project_metadata(project_id, project_list_df)

    process_item_dict = {}
    # Check if metadata is provided. get_project_metadata() returns None when the project
    # is missing from the masterfile (e.g. deprecated while its items were still enqueued),
    # so this guard has to run BEFORE any subscript on the result - it used to come after
    # `project_metadata["project_name"]` and was therefore unreachable (TypeError first).
    if not project_metadata or not isinstance(project_metadata, dict):
        logger.error(f"Invalid metadata provided for file: {raw_filename}")
        print(f"[ERROR] Invalid metadata provided for file: {raw_filename}")
        process_item_dict["transform_info"] = {"transform_error": "no_metadata_provided"}
        return False, process_item_dict
    project_name = project_metadata["project_name"]

    # PREAGGREGATED projects have no granular data and never produce eval parquet -
    # they're handled entirely by preaggregated_engine, which re-globs the weekly raw
    # folder for whatever source files currently exist and, per declared source grain,
    # writes a real QL-ladder table (every level is in cfg.ALL_QL_LEVELS; the module also
    # cascades missing coarser levels via build_ladder()/_rollup() - see that module's
    # docstring). There is no legacy CSV path anymore.
    # "AGGREGATE" is the legacy DSL value for this module (back-compat only) -
    # canonicalised to "PREAGGREGATED" immediately so the rest of this function (and
    # every log line below) only ever deals with the current name.
    project_config = project_metadata.get("project_config", {}) or {}
    module = project_config.get("module", None)
    if module == "AGGREGATE":
        module = "PREAGGREGATED"
    granularity = project_metadata.get("granularity", "label")
    if module == "PREAGGREGATED" and granularity == "label":
        logger.warning(
            "Project %s: module PREAGGREGATED but masterfile Granularity is 'label' - "
            "check whether the registry or the DSL config is stale", project_id,
        )
    if module == "PREAGGREGATED":
        result, process_item_dict = process_preaggregated_item(item, project_metadata)

        generate_report(
            folder=pu.get_week_folder(data_week, project_id, RAWDATA_BASE_DIR)["path"],
            rawfile=raw_filename,
            ingestion_result=result,
            project_id=item["project_id"],
            data_week=item["data_week"],
            project_metadata=project_metadata,
            log=process_item_dict.get("transform_info"),
            output_filenames=process_item_dict.get("output_filenames"),
            content_weeks=process_item_dict.get("content_weeks"),
        )

        return result, {
            "transform_info": process_item_dict.get("transform_info"),
            "content_weeks": process_item_dict.get("content_weeks", ""),
            "output_filenames": process_item_dict.get("output_filenames", ""),
            # No parquet ever exists for PREAGGREGATED items: pre-mark them so the QL
            # stage doesn't churn on them every run (they enter the ladder in a later
            # phase). Marker value stays "aggregate" - queues.py/the CSV column are out
            # of scope for this rename.
            "ql_sync": "aggregate",
        }

    # Acquire file path
    raw_file_folder = pu.get_week_folder(data_week, project_id, RAWDATA_BASE_DIR)["path"]
    raw_file_path = os.path.join(raw_file_folder, raw_filename)

    logger.debug(f"Processing file: {raw_file_path} for project: {project_name} - Data Week: {data_week}")

    if not os.path.exists(raw_file_path):
        logger.error(f"Raw File Path does not exist: {raw_file_path}")
        print(f"Raw File Path does not exist: {raw_file_path}")
        process_item_dict["transform_info"] = {"transform_error": "source_file_doesnt_exist"}
        return False, process_item_dict

    # Process the file
    result, process_file_dict = process_file(raw_file_path, project_metadata, data_week)

    # Generate ingest report (written to disk next to the raw file - see generate_report)
    generate_report(
            folder=raw_file_folder,
            rawfile=raw_filename,
            ingestion_result=result,
            project_id=item["project_id"],
            data_week=item["data_week"],
            project_metadata=project_metadata,
            log=process_file_dict.get("transform_info"),
            source_info=process_file_dict.get("source_info"),
            output_filenames=process_file_dict.get("output_filenames"),
            content_weeks=process_file_dict.get("content_weeks"),
    )

    process_item_dict = {
        "transform_info"    : process_file_dict.get("transform_info"),
        "content_weeks"     : process_file_dict.get("content_weeks", ""),
        "output_filenames"  : process_file_dict.get("output_filenames", ""),
    }

    return result, process_item_dict


def _preaggregated_week_key(item):
    """(project_id, week) for a PREAGGREGATED queue item, None for anything else (or when
    the key can't be determined - process_item() then reports the problem as usual)."""
    try:
        project_metadata = pu.get_project_metadata(item["project_id"], project_list_df)
        if not isinstance(project_metadata, dict):
            return None
        module = (project_metadata.get("project_config") or {}).get("module")
        if module not in ("PREAGGREGATED", "AGGREGATE"):
            return None
        week = pd.to_datetime(item["data_week"], errors="coerce")
        if pd.isna(week):
            return None
        return item["project_id"], week.strftime("%Y-%m-%d")
    except Exception:
        logger.exception("Could not determine the PREAGGREGATED week key of item %s", item.get("item_id"))
        return None


def transform_enqueued_items():
    total_enqueued = transformation_queue.count(status="enqueued")
    print(f"[INFO] Transforming enqueued files ({total_enqueued} files)")
    logger.info(f"Transforming enqueued files ({total_enqueued} files)")

    # NOTE: the queue lookup cache is NOT refreshed here anymore - cache refresh is
    # decoupled from the pipeline run (main.py --cache-sync / --auto --refresh-cache).

    success_count = 0
    failed_count = 0
    deduplicated_count = 0
    queue_write_failures = 0
    # PREAGGREGATED items re-glob their whole week folder: whichever file triggered them,
    # every item of the same project-week produces the same QL tables. Process each
    # project-week once per run; later items of it are marked transformed with a pointer
    # to the item that did the work. Local to this run on purpose (nothing persisted) -
    # a later run that enqueues a new file re-processes the week from scratch. Only
    # successes are recorded, so a failed item lets the next one of the week retry.
    preaggregated_done = {}   # (project_id, week) -> (item_id, filename, content_weeks)

    for i in range(total_enqueued):
        enqueued_item = transformation_queue.pop()
        if not enqueued_item:
            logger.warning(f"Queue empty before expected!")
            break
        enqueued_item_id = enqueued_item['item_id']
        logger.debug(f"[{i+1}/{total_enqueued}] Processing Item ID {enqueued_item_id}: {enqueued_item}")

        print(f"[{i+1}/{total_enqueued}] Processing ItemID {enqueued_item_id} | {enqueued_item['project_id']} | {enqueued_item['project_name']} | WE {enqueued_item['data_week']}")

        preagg_key = _preaggregated_week_key(enqueued_item)
        if preagg_key in preaggregated_done:
            done_item_id, done_filename, done_content_weeks = preaggregated_done[preagg_key]
            deduplicated_count += 1
            logger.info(
                "Item %s (%s, week %s, file %s) not re-processed: project-week already "
                "transformed in this run by item %s (file %s)",
                enqueued_item_id, preagg_key[0], preagg_key[1], enqueued_item.get("filename"),
                done_item_id, done_filename,
            )
            transform_info = {
                "project_id": preagg_key[0],
                "deduplicated_by_item": done_item_id,
                "deduplicated_by_file": done_filename,
            }
            try:
                generate_report(
                    folder=pu.get_week_folder(pd.to_datetime(enqueued_item["data_week"]),
                                              enqueued_item["project_id"], RAWDATA_BASE_DIR)["path"],
                    rawfile=enqueued_item["filename"],
                    ingestion_result=True,
                    project_id=enqueued_item["project_id"],
                    data_week=enqueued_item["data_week"],
                    project_metadata=pu.get_project_metadata(enqueued_item["project_id"], project_list_df),
                    log=transform_info,
                )
            except Exception:
                logger.exception("Could not write the report of deduplicated item %s", enqueued_item_id)
            try:
                transformation_queue.complete_transform(enqueued_item_id, "transformed", {
                    "output_filenames": json.dumps([]),
                    "content_weeks": json.dumps(done_content_weeks),
                    "transform_info": json.dumps(transform_info),
                    "ql_sync": "aggregate",
                })
            except Exception:
                queue_write_failures += 1
                logger.exception(
                    "Failed to record deduplicated result for item %s in the transformation queue",
                    enqueued_item_id,
                )
            continue

        # START PROCESSING ENQUEUED ITEM
        # Per-item fault isolation: an exception escaping process_item() must never leave
        # this loop - it would kill the run, leave every remaining item `enqueued` forever
        # and skip the QL / Power BI stages, with the traceback only on the runner's
        # stderr (which nobody sees). Log it with the full traceback into the shared log
        # and turn it into an ordinary failed result, so the item is marked `failed`
        # below (transform_error = unhandled_exception) and the loop moves on.
        try:
            result, process_dict = process_item(enqueued_item)
        except Exception as e:
            logger.exception(
                "Unhandled exception processing item %s (project %s '%s', week %s, file %s) "
                "- marking it failed and continuing with the next item",
                enqueued_item_id, enqueued_item.get("project_id"), enqueued_item.get("project_name"),
                enqueued_item.get("data_week"), enqueued_item.get("filename"),
            )
            print(f"[ERROR] Unhandled exception processing ItemID {enqueued_item_id}: {type(e).__name__}: {e}")
            result = False
            process_dict = {
                "transform_info": {
                    "transform_error": "unhandled_exception",
                    "exception_type": type(e).__name__,
                    "exception_message": str(e)[:500],
                }
            }

        output_filenames    = process_dict.get("output_filenames", "")
        content_weeks       = process_dict.get("content_weeks", "")
        ql_sync             = process_dict.get("ql_sync", None)

        # `or {}`: process_item() may hand back transform_info=None on some failure paths.
        transform_info      = process_dict.get("transform_info") or {}
        transform_error     = transform_info.get("transform_error", {})


        # Validate processing output
        if result:
            transform_result = "transformed"
            success_count += 1
            if preagg_key is not None:
                preaggregated_done[preagg_key] = (enqueued_item_id, enqueued_item.get("filename"), content_weeks)
            logger.info(f"Processed and saved: {output_filenames} - Content Weeks: {content_weeks}")
        else:
            transform_result = "failed"
            failed_count += 1
            print(f"Transformation failed: {transform_error}")
            logger.error(f"Failed to process: {enqueued_item['filename']} ({transform_error})")

        # Enqueue
        # transform_info's own "etl" sub-dict still carries objective_resolution_detail
        # verbatim (the raw ETL log). Drop it before serializing into the queue CSV -
        # it's unbounded (one entry per rater/queue) and lives only in the .jsonl file
        # generate_report() writes next to the raw file, never in the queue at all.
        transform_info_for_csv = transform_info
        etl_log = transform_info.get("etl") if isinstance(transform_info, dict) else None
        if isinstance(etl_log, dict) and "objective_resolution_detail" in etl_log:
            transform_info_for_csv = dict(transform_info)
            transform_info_for_csv["etl"] = {
                k: v for k, v in etl_log.items() if k != "objective_resolution_detail"
            }

        updates = {
            "output_filenames": json.dumps(output_filenames),
            "content_weeks": json.dumps(content_weeks),
            "transform_info": json.dumps(transform_info_for_csv),
        }
        if ql_sync:
            updates["ql_sync"] = ql_sync
        try:
            transformation_queue.complete_transform(enqueued_item_id, transform_result, updates)
        except Exception:
            # A queue-file write failure must not take the run down silently either. The
            # item keeps its `enqueued` status and is simply retried on the next run.
            queue_write_failures += 1
            logger.exception(
                "Failed to record transform result '%s' for item %s in the transformation queue",
                transform_result, enqueued_item_id,
            )
            print(f"[ERROR] Failed to update the transformation queue for ItemID {enqueued_item_id}")

        # END PROCESSING ENQUEUED ITEM

    summary = (
        f"Transformation complete: {success_count + failed_count + deduplicated_count}/{total_enqueued} items processed "
        f"- {success_count} transformed, {failed_count} failed"
        + (f", {deduplicated_count} PREAGGREGATED item(s) not re-processed (project-week already "
           f"transformed in this run)" if deduplicated_count else "")
        + (f", {queue_write_failures} queue update(s) failed" if queue_write_failures else "")
    )
    print(f"[INFO] {summary}")
    logger.info(summary)

    return success_count
