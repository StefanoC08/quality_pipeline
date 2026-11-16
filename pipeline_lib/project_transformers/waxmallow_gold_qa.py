# Waxmallow (Falcon Whatsapp External Ratings, mercury a01TR000011RENbYAO) — gold-label QA.
#
# Shared implementation behind the segment modules:
#   mod_a01TR000011RENbYAO-0_Waxmallow.py  -> SRT  ratings (segment "Main")
#   mod_a01TR000011RENbYAO-1_Waxmallow.py  -> ADAP ratings (segment "QF")
#   mod_a01TR000011RENbYAO-2_Waxmallow.py  -> SRT  ratings of the VSR MOS workflow (segment
#                                             "VSR MOS", FOB-628: same Mercury project, own
#                                             segment and folder; phase "VSR", SRT only)
# Each segment keeps only its own platform's rows, whatever file lands in its folder, so the QL
# "workflow" level is the per-platform score and ql-project (recomputed across both segments)
# is the PM's "Overall" - her overall is the pooled pass rate, i.e. the two platform rates
# weighted by their rating counts, which is exactly what summing the two segments' counters gives.
# Not a "mod_" file on purpose: resolve_project_module() must only ever find the wrappers.
#
# Source: the PM's own generate_qa_review_v<phase>.py script, dropped as-is into the week folder
# (dataset_type "ANY"; masterfile files_filter `contains: ["QA_Review_"]` on both segments).
# Quality on this program is not audited job by job: a fixed set of videos is QA'd once into a
# reconciled gold MOS, and every contributor rating of a gold video - on SRT and on ADAP alike -
# is scored against it: Pass iff |contributor MOS - gold MOS| <= 1. The script already resolves
# the SRT ID for both platforms, keeps PROD only and excludes the gold reviewers.
# Two shapes of the same data are accepted (identical rows, same diff key):
#
#   *QA_Review_*_pipeline.csv  the flat export added to her script for us (one row per scored
#                              rating, with the rating date) - the weekly delivery format, one
#                              file per platform (Waxmallow_SRT_QA_Review_<date>_pipeline.csv /
#                              Waxmallow_ADAP_QA_Review_<date>_pipeline.csv). Its contract is
#                              documented in the script's PIPELINE EXPORT section.
#                              The file name carries no phase (it changes with the phase; the
#                              name must not): the phase is the row's `phase` column. The read
#                              is tolerant to script edits - columns are matched by name in any
#                              order, extra ones ignored; video_filename, srt_id, platform,
#                              contributor_mos, gold_mos are required, the rest optional:
#                              phase (fallback module_config "default_phase"), rating_date
#                              (fallback reporting week), env (fallback PROD), result (fallback
#                              recomputed from the MOS pair), locale (never used).
#   V<n>_QA_Review_<date>.xlsx  the client workbook itself (both platforms), phase from the file name (one sheet per locale
#                                              plus "All Locales", each stacking summary /
#                                              contributor / agreement-detail blocks). Only the
#                                              agreement-detail block of "All Locales" is read;
#                                              no rating date. Kept for backfilling the weeks
#                                              delivered before the CSV export existed.
#
# The dispatcher's df is only the first sheet / a generic read, so the file is re-read from
# module_config["raw_file_path"]. Locale is not taken from the source: the objective resolver
# maps the SRT ID to the same PO/market.
#
# Both shapes are CUMULATIVE over the phase. A week's rows are therefore the ratings not already
# present in any QA Review file (either shape) of an EARLIER week folder of this project, keyed
# by (phase, video, SRT ID, platform): a rating belongs to the reporting week it first appears in and
# keeps the result it had then (a later gold correction does not restate a past week). A skipped
# week loses nothing - its ratings land in the next delivered one. Re-processing a week re-derives
# the same diff, so it is idempotent as long as the earlier files are untouched. The rating date,
# when present, only drives job_date/content_week.
#
# Mapping onto the eval table (base "audit", no job override, so score == pooled pass rate, the
# PM's own formula, at every level):
#   job_id  = video filename       (NOT run through id_format_check: filenames contain 'e';
#                                   a repeated rating of the same video gets "#k")
#   label   = platform (SRT/ADAP)  -> standard ladder = overall, label ladder = per platform
#   rater   = SRT ID, auditor = GOLD_<phase>, rater/auditor_response = contributor/gold MOS
#   job_date = rating_date (CSV), else the reporting week

import os
import re
import glob

import pandas as pd
from pipeline_lib.project_transformers import transformer_utils as tu

import logging
logger = logging.getLogger(__name__)


CSV_NAME_RE = re.compile(r"QA_Review_.*_pipeline\.csv$", re.IGNORECASE)
XLSX_NAME_RE = re.compile(r"^(V\d+)_QA_Review_.*\.xlsx$", re.IGNORECASE)
WEEK_FOLDER_RE = re.compile(r"^WE (\d{4})\.(\d{2})\.(\d{2})$")

DEFAULT_SHEET = "All Locales"
DEFAULT_TOLERANCE = 1.0
DETAIL_COLUMNS = ["Video Filename", "SRT ID", "Platform", "Contributor MOS", "Gold MOS", "Result"]
CSV_REQUIRED = ["video_filename", "srt_id", "platform", "contributor_mos", "gold_mos"]
PLATFORMS = {"SRT", "ADAP"}
KEY = ["phase", "job_id", "rater_id", "parent_label"]


def _normalize_srt_id(val):
    """SRT IDs come back from Excel as int (or float when the column holds a blank)."""
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return pd.NA
    if isinstance(val, float) and val.is_integer():
        val = int(val)
    s = str(val).strip().strip("'\"")
    return s or pd.NA


def _source_kind(path):
    """'csv' / 'xlsx' for a QA Review source file name, else None."""
    name = os.path.basename(path)
    if CSV_NAME_RE.search(name):
        return "csv"
    if XLSX_NAME_RE.match(name):
        return "xlsx"
    return None


def _read_workbook(path, sheet_name):
    """The agreement-detail block of one QA Review sheet, in the common row shape.

    The block starts at the row whose first cell is "Video Filename" and ends at the first
    blank row (or the end of the sheet)."""
    raw = pd.read_excel(path, sheet_name=sheet_name, header=None, engine="openpyxl")
    starts = raw.index[raw.iloc[:, 0].astype(str).str.strip() == DETAIL_COLUMNS[0]]
    if len(starts) != 1:
        raise ValueError(f"expected one '{DETAIL_COLUMNS[0]}' header in sheet '{sheet_name}', found {len(starts)}")
    header_row = starts[0]
    header = [str(v).strip() for v in raw.iloc[header_row].tolist()]
    missing = [c for c in DETAIL_COLUMNS if c not in header]
    if missing:
        raise ValueError(f"agreement detail in sheet '{sheet_name}' is missing column(s): {missing}")

    block = raw.iloc[header_row + 1:].copy()
    block.columns = header
    blank = block[DETAIL_COLUMNS].isna().all(axis=1).to_numpy()
    if blank.any():
        block = block.iloc[:blank.argmax()]
    block = block.reset_index(drop=True)

    phase = XLSX_NAME_RE.match(os.path.basename(path)).group(1).upper()
    return pd.DataFrame({
        "phase": pd.Series(phase, index=block.index, dtype="string"),
        "job_id": block["Video Filename"].astype("string").str.strip(),
        "rater_id": block["SRT ID"].map(_normalize_srt_id).astype("string"),
        "parent_label": block["Platform"].astype("string").str.strip().str.upper(),
        "mos": pd.to_numeric(block["Contributor MOS"], errors="coerce"),
        "gold": pd.to_numeric(block["Gold MOS"], errors="coerce"),
        "result": block["Result"].astype("string").str.strip().str.lower(),
        "rating_date": pd.Series(pd.NA, index=block.index, dtype="string"),
        "env": pd.Series("PROD", index=block.index, dtype="string"),
    })


def _read_csv(path, default_phase):
    """The flat pipeline export, in the common row shape (every cell read as text)."""
    raw = pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    raw.columns = [c.strip().lower() for c in raw.columns]
    missing = [c for c in CSV_REQUIRED if c not in raw.columns]
    if missing:
        raise ValueError(f"pipeline export is missing required column(s): {missing}")

    def text(col):
        if col not in raw.columns:
            return pd.Series(pd.NA, index=raw.index, dtype="string")
        return raw[col].astype("string").str.strip().replace("", pd.NA)

    return pd.DataFrame({
        "phase": text("phase").str.upper().fillna(default_phase),
        "job_id": text("video_filename"),
        "rater_id": text("srt_id").map(_normalize_srt_id).astype("string"),
        "parent_label": text("platform").str.upper(),
        "mos": pd.to_numeric(text("contributor_mos"), errors="coerce"),
        "gold": pd.to_numeric(text("gold_mos"), errors="coerce"),
        "result": text("result").str.lower(),
        "rating_date": text("rating_date"),
        "env": text("env").str.upper(),
    })


def _number_repeats(df):
    """A rater can rate the same gold video more than once (seen on SRT: the same pair served
    twice the same day) and the PM counts every rating. The k-th repeat of a (phase, video,
    rater, platform) gets job_id "<video>#k" (k >= 2) so it survives the eval dedup and the
    weekly diff. Numbering follows file order, which the cumulative export keeps stable."""
    occurrence = df.groupby(["phase", "job_id", "rater_id", "parent_label"], dropna=False).cumcount()
    repeat = occurrence > 0
    df.loc[repeat, "job_id"] = df.loc[repeat, "job_id"] + "#" + (occurrence[repeat] + 1).astype(str)
    return df


def read_source(path, sheet_name, default_phase):
    if _source_kind(path) == "csv":
        df = _read_csv(path, default_phase)
    else:
        df = _read_workbook(path, sheet_name)
    return _number_repeats(df)


def earlier_files(raw_file_path):
    """QA Review files (either shape, any phase) in week folders strictly before this file's."""
    week_dir = os.path.dirname(raw_file_path)
    project_dir = os.path.dirname(week_dir)
    m = WEEK_FOLDER_RE.match(os.path.basename(week_dir))
    if not m:
        raise ValueError(f"raw file is not inside a 'WE yyyy.mm.dd' folder: {week_dir}")
    this_week = tuple(m.groups())

    found = []
    for folder in glob.glob(os.path.join(project_dir, "WE *")):
        fm = WEEK_FOLDER_RE.match(os.path.basename(folder))
        if not fm or tuple(fm.groups()) >= this_week:
            continue
        for f in os.listdir(folder):
            if _source_kind(f):
                found.append(os.path.join(folder, f))
    return sorted(found)


def adhoc_transform(stats, mod_config, platform):
    raw_file_path = mod_config.get("raw_file_path")
    sheet_name = mod_config.get("sheet_name", DEFAULT_SHEET)
    tolerance = float(mod_config.get("tolerance", DEFAULT_TOLERANCE))
    reporting_week = mod_config.get("reporting_week")
    default_phase = str(mod_config.get("default_phase", "UNSPECIFIED")).strip().upper()
    stats["tolerance"] = tolerance

    if not raw_file_path:
        stats["transform_error"] = "raw_file_path_missing_from_module_config"
        return pd.DataFrame()
    kind = _source_kind(raw_file_path)
    if not kind:
        stats["transform_error"] = f"unexpected_filename: {os.path.basename(raw_file_path)}"
        return pd.DataFrame()
    stats["source_shape"] = "csv" if kind == "csv" else f"xlsx:{sheet_name}"

    try:
        df = read_source(raw_file_path, sheet_name, default_phase)
    except ValueError as e:
        stats["transform_error"] = f"source_unreadable: {e}"
        return pd.DataFrame()
    stats["rows_initial"] = len(df)
    stats["phases"] = sorted(df["phase"].dropna().unique().tolist())
    stats["rows_phase_defaulted"] = int((df["phase"] == default_phase).sum())

    rows_before = len(df)
    df = df[df["env"].fillna("PROD") == "PROD"].copy()
    stats["skipped_not_prod"] = rows_before - len(df)

    rows_before = len(df)
    df = df[df["parent_label"].isin(PLATFORMS)].copy()
    stats["skipped_unknown_platform"] = rows_before - len(df)

    # This segment's platform only (the legacy workbook carries both; a CSV dropped into the
    # wrong segment folder is emptied here instead of polluting the other platform's scores).
    rows_before = len(df)
    df = df[df["parent_label"] == platform].copy()
    stats["skipped_other_platform"] = rows_before - len(df)
    if df.empty and stats["skipped_other_platform"]:
        stats["transform_error"] = f"no_{platform.lower()}_rows_in_file"
        return pd.DataFrame()

    rows_before = len(df)
    df = df[df["job_id"].notna() & df["mos"].notna() & df["gold"].notna()].copy()
    stats["skipped_missing_video_or_mos"] = rows_before - len(df)

    # Rater id is validated like every other module (a mangled Excel id must not slip through);
    # the job id is a filename and is deliberately left out of the check.
    df = tu.apply_id_checks(df, stats, ["rater_id"])

    rows_before = len(df)
    df = df.drop_duplicates(subset=KEY, keep="first")
    stats["skipped_duplicate_rating"] = rows_before - len(df)

    # The PM's Result column is what she reports; the recomputation is only a cross-check.
    recomputed = (df["mos"] - df["gold"]).abs().le(tolerance)
    reported = df["result"].map({"pass": True, "fail": False})
    mismatch = reported.notna() & (reported != recomputed)
    stats["result_mismatch_rows"] = int(mismatch.sum())
    if mismatch.any():
        logger.warning(f"Waxmallow: {int(mismatch.sum())} rows whose Result disagrees with |MOS-gold|<={tolerance}")
    df["is_correct"] = reported.fillna(recomputed).astype("boolean")

    # Weekly increment: drop every rating already delivered in an earlier week.
    try:
        previous = earlier_files(raw_file_path)
    except ValueError as e:
        stats["transform_error"] = str(e)
        return pd.DataFrame()
    stats["earlier_files"] = [os.path.relpath(p, os.path.dirname(os.path.dirname(raw_file_path))) for p in previous]
    if previous:
        try:
            seen = pd.concat([read_source(p, sheet_name, default_phase)[KEY] for p in previous], ignore_index=True)
        except ValueError as e:
            stats["transform_error"] = f"earlier_file_unreadable: {e}"
            return pd.DataFrame()
        seen = seen.astype("string").drop_duplicates()
        rows_before = len(df)
        df = df.merge(seen, on=KEY, how="left", indicator=True)
        df = df[df["_merge"] == "left_only"].drop(columns="_merge")
        stats["skipped_already_reported"] = rows_before - len(df)

    if df.empty:
        stats["transform_error"] = f"no_new_{platform.lower()}_ratings_this_week"
        return pd.DataFrame()

    df["job_date"] = df["rating_date"].fillna(reporting_week)
    stats["rows_rating_date_from_reporting_week"] = int(df["rating_date"].isna().sum())
    df["auditor_id"] = "GOLD_" + df["phase"]
    df["rater_response"] = df["mos"].map(lambda v: f"{v:g}")
    df["auditor_response"] = df["gold"].map(lambda v: f"{v:g}")
    df["is_label_binary"] = False
    df["confusion_type"] = pd.NA
    df["weight"] = 1.0
    df["audit_queue_name"] = df["phase"]
    df["rating_queue_id"] = pd.NA
    df["rating_queue_name"] = pd.NA

    keep = [
        "job_date", "rater_id", "auditor_id", "job_id",
        "rating_queue_id", "rating_queue_name", "audit_queue_name",
        "parent_label", "rater_response", "auditor_response",
        "is_correct", "is_label_binary", "confusion_type", "weight",
    ]
    df = df[keep].reset_index(drop=True)
    stats["rows_final"] = len(df)
    return df


def transform(df, project_metadata, platform, etl_module):
    """Entry point for the per-segment wrappers; `platform` is "SRT" or "ADAP"."""
    if platform not in PLATFORMS:
        raise ValueError(f"unknown Waxmallow platform '{platform}' (expected one of {sorted(PLATFORMS)})")
    stats = {"etl_module": etl_module, "platform": platform}

    project_config = project_metadata.get("project_config", {}) or {}
    module_config = project_config.get("module_config", {}) or {}

    # The dispatcher's df is not used - the module re-reads the file itself, so the report's
    # funnel starts from rows_initial (the source's rating rows), not len(df).
    out = adhoc_transform(stats, module_config, platform)
    stats["rows_after_transformation"] = len(out)
    return out, stats
