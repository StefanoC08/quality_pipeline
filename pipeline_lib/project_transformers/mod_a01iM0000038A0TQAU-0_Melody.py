# Project a01iM0000038A0TQAU — Falcon MF Audio (Melody), FOB-571
#
# Multi-review ordinal (base `ordm`), consensus PRECOMPUTED here (DSL `consensus_rule:
# precomputed`, written in `auditor_response`), LABEL-based agreement (DSL `agreement_unit: label`).
# Source: HALO/SRT exports, one row per (job, rater) response; the rater's answers sit in a JSON
# `payload` cell: {"type":"TAGGING","role":"RESULT","payload":[{"values":{<field>: <answer>}}]}.
#
# Scoring is aligned with the PM team's own "MF Audio Production Workbook" (How to Use tab,
# 2026-11-09, and the agreement rules Amy Sutton shared on 2026-11-12), which is the reference
# the WBR numbers are checked against:
#   Voting ratings: audio_reviewable "Yes" (content unavailable / foreign language excluded).
#   Scored ratings: the voting ones with one_human_speaker "Yes" - no-speaker ratings VOTE in
#       the consensus but are not scored (the only reading that reproduces the workbook).
#   Consensus per (job, dimension) over ALL the project's ratings, whatever their week: most
#       common rating, a tie goes to the rating closest to the job's mean (higher on equal
#       distance), no minimum number of ratings. fact_ordm only sees one week, hence the
#       precomputation in the project index below.
#   Training tabs (clean_train) are scored like production, as the workbook does.
#   Clean workflows (clean_prod, spk_clean_prod): one scored dimension, `audio_quality`.
#   Noisy workflows (noisy_prod, video_vion_noisy_prod): three dimensions `nmos`/`smos`/`omos`,
#       each scored independently; the contributor's noisy agreement is the mean of the three.
#   Combined: weighted by RATINGS count across both workflows.
# This is reproduced with label weights: a clean rating carries weight 1 on its one label, a
# noisy rating 1/3 on each of its three labels, so every rating weighs 1 and the weighted label
# score (fact_ordm: weight_correct / weight_total) equals the workbook's combined figure.
# All dimensions use the 5-point scale Bad/Poor/Fair/Good/Excellent (encoded 1..5, so
# fact_ordm's TRY_CAST can apply the +/-1 tolerance). `one_human_speaker` is NOT an agreement
# dimension in the workbook (it is a separate "speaker accuracy" KPI) and is not emitted; it
# only gates eligibility together with `audio_reviewable` (see above).
#
# Export shapes handled:
#   * Old daily exports (until ~2026-10-26): srt_annotator_id/srt_job_id/srt_queue_* plus a `ds`
#     column that is a CUMULATIVE SNAPSHOT date, not the rating date: every ds partition repeats
#     every response seen so far. Rating date priority (the PM workbook's intent - mf_refresh
#     build.py takes `submitted_pt` when the file has it, `ds` as an "approx" fallback - made
#     deterministic instead of depending on which file it happens to read first):
#       1. the row's own `submitted_pt`;
#       2. the response's `submitted_pt` from ANY other project file (a new-format export that
#          re-covers old weeks, e.g. the PM's "WA Call Report 10_05-11_2" kept in WE 2026.10.02);
#       3. the FIRST ds at which the response_id appears in any of the project's raw files.
#   * New exports (2026-10-30 on): multi-tab workbooks (one tab per queue, sometimes the same
#     queue twice - e.g. "Clean" and "Clean 115"), `submitted_pt` = actual rating date (PT),
#     rater as `srt_user_id` - absent on some tabs, which only carry the HALO `annotator_id`;
#     those are mapped to the SRT id through the HALO->SRT pairs seen in the project's files,
#     completed by the DSL `module_config.halo_rater_map` ({halo_id: srt_id}) for raters never
#     exported with their SRT id.
#     A few rows have a blank srt_job_id: mapped through halo_job_id the same way.
# Files are cumulative/overlapping and the PM drops the same file in several week folders, so
# each file keeps only the responses rated in ITS folder's week (reporting_week). Overlapping
# files in one folder collapse in fact_ordm's (job, rater, label) dedup.

import glob
import json
import os

import pandas as pd
import pipeline_lib.pipeline_utils as pu
from pipeline_lib.project_transformers import transformer_utils as tu

import logging
logger = logging.getLogger(__name__)


RATER_SRT_COLUMNS  = ["srt_annotator_id", "srt_user_id"]     # SRT rater id (old / new export)
RATER_HALO_COLUMNS = ["halo_annotator_id", "annotator_id"]   # HALO rater id (old / new export)
JOB_SRT_COLUMN     = "srt_job_id"
JOB_HALO_COLUMN    = "halo_job_id"

# Rated date: `submitted_pt` ("YYYY-MM-DD HH:MM:SS.mmm America/Los_Angeles") when present,
# else the first-seen `ds` snapshot date of the response across the project's files.
SUBMITTED_COLUMN = "submitted_pt"
SNAPSHOT_COLUMN  = "ds"

REQUIRED_COLUMNS = [JOB_SRT_COLUMN, "response_id", "payload"]

REVIEWABLE_FIELD = "audio_reviewable"
REVIEWABLE_OK    = "yes"
SPEAKER_FIELD    = "one_human_speaker"
SPEAKER_OK       = "yes"

SCALE = {"bad": "1", "poor": "2", "fair": "3", "good": "4", "excellent": "5"}

# workflow -> {label: weight}; a row's workflow is detected from the dimensions in its payload.
WORKFLOW_LABELS = {
    "noisy": {"nmos": 1 / 3, "smos": 1 / 3, "omos": 1 / 3},
    "clean": {"audio_quality": 1.0},
}

RAW_FILE_PREFIX = "Melody_"
RAW_FILE_EXTS   = (".xlsx", ".xls", ".csv")


# --------------------------------------------------------------------------------------------
# Loading
# --------------------------------------------------------------------------------------------

def _read_workbook(file_path):
    """All tabs of a workbook, concatenated (each tab tagged with its name). Training tabs are
    included ON PURPOSE: the PM workbook scores them too (WE 10/9 counts 311 clean_train
    ratings); their queue_name keeps them distinguishable downstream."""
    with pd.ExcelFile(file_path, engine="openpyxl") as workbook:
        sheets = list(workbook.sheet_names)
        frames = []
        for name in sheets:
            frame = pd.read_excel(workbook, sheet_name=name, dtype=str, keep_default_na=False)
            if frame.empty:
                continue
            frame.columns = [str(c).strip() for c in frame.columns]
            # A tab named after its workflow supplies queue_name when the column is absent.
            if "queue_name" not in frame.columns:
                frame["queue_name"] = name.strip()
            frame["_source_sheet"] = name
            frames.append(frame)
    logger.info(f"Loaded Melody sheet(s) {sheets} from {os.path.basename(file_path)}")
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True) if len(frames) > 1 else frames[0]


def load_source(file_path):
    """Load a Melody export: every non-training tab of a workbook, or a plain CSV."""
    if os.path.splitext(file_path)[1].lower() in (".xlsx", ".xls"):
        return _read_workbook(file_path)
    return pu.load_df_from_filepath(file_path)


# --------------------------------------------------------------------------------------------
# Project-wide index (first-seen ds per response, HALO -> SRT id maps)
# --------------------------------------------------------------------------------------------

_INDEX_CACHE = {}


def _project_raw_files(raw_file_path):
    """Every Melody raw export in the project's raw tree (all week folders)."""
    project_root = os.path.dirname(os.path.dirname(os.path.abspath(raw_file_path)))
    files = []
    for path in glob.glob(os.path.join(project_root, "*", "*")):
        name = os.path.basename(path)
        if name.startswith(RAW_FILE_PREFIX) and name.lower().endswith(RAW_FILE_EXTS) \
                and not name.startswith("~$"):
            files.append(path)
    return sorted(files)


def _first_value(df, columns):
    """Row-wise first non-blank value among `columns` (blank string when none)."""
    out = pd.Series("", index=df.index, dtype=object)
    for col in columns:
        if col in df.columns:
            out = out.where(out != "", _text(df[col]))
    return out


def _text(series):
    """Stripped string values, blank for NA (tabs concatenated with different columns leave
    NaN in the cells of the columns a tab doesn't have - astype(str) alone would give "nan")."""
    return series.fillna("").astype(str).str.strip()


def _pair_map(keys, values):
    """key -> most frequent non-blank value (ambiguous keys resolve to their dominant value)."""
    pairs = pd.DataFrame({"k": keys, "v": values})
    pairs = pairs[(pairs["k"] != "") & (pairs["v"] != "")]
    if pairs.empty:
        return {}
    counts = pairs.groupby(["k", "v"]).size().reset_index(name="n")
    counts = counts.sort_values(["k", "n"], ascending=[True, False]).drop_duplicates("k")
    return dict(zip(counts["k"], counts["v"]))


def _pick_consensus(values):
    """PM-workbook consensus of one (job, dimension): the most common rating; a tie goes to the
    tied rating closest to the mean of ALL the job's ratings, the higher one on equal distance.
    On equal distance build.py's `min(tied, key=...)` keeps the tied rating met FIRST in its
    input order (file-name order) - not reproducible from our side; "higher" matched every
    weekly figure of the workbook (10/30 Noisy: the lower pick is off by 0.1 pt).
    No minimum number of ratings: a lone rating is its own consensus."""
    counts = values.value_counts()
    top = counts.index[counts == counts.max()]
    if len(top) == 1:
        return top[0]
    mean = values.mean()
    dist = [(abs(v - mean), -v) for v in top]
    return top[dist.index(min(dist))]


def _consensus_map(frames):
    """(srt job_id, dimension) -> consensus step ("1".."5") over every voting rating of the
    project: one per response_id with audio_reviewable "Yes" - WHATEVER the speaker answer.
    Only that combination (no-speaker ratings vote but are not scored) reproduces every cell of
    the workbook's Combined Trends from its own Raw Data (checked 2026-11-16, WE 10/2-11/6)."""
    if not frames:
        return {}
    allr = pd.concat(frames, ignore_index=True)
    allr = allr[(allr["response_id"] != "") & (allr["job_id"] != "")]
    allr = allr.drop_duplicates(subset="response_id")
    values = allr["payload"].apply(_parse_payload)
    ok = values.apply(lambda v: v is not None
                      and _norm(v.get(REVIEWABLE_FIELD)) == REVIEWABLE_OK).astype(bool)
    allr, values = allr[ok], values[ok]
    parts = []
    for label in {l for labels in WORKFLOW_LABELS.values() for l in labels}:
        step = values.apply(lambda v: SCALE.get(_norm(v.get(label))))
        sel = step.notnull()
        parts.append(pd.DataFrame({"job_id": allr.loc[sel, "job_id"].values, "label": label,
                                   "x": step[sel].astype(int).values}))
    ratings = pd.concat(parts, ignore_index=True)
    if ratings.empty:
        return {}
    picked = ratings.groupby(["job_id", "label"])["x"].apply(_pick_consensus)
    return {k: str(int(v)) for k, v in picked.items()}


def _project_index(raw_file_path):
    files = _project_raw_files(raw_file_path)
    key = tuple((f, os.path.getmtime(f), os.path.getsize(f)) for f in files)
    if key in _INDEX_CACHE:
        return _INDEX_CACHE[key]

    loaded = []
    first_ds, first_sub, rater_keys, rater_vals, job_keys, job_vals = [], [], [], [], [], []
    for path in files:
        try:
            df = load_source(path)
        except Exception as e:  # an unreadable sibling must not block this file
            logger.warning(f"Melody index: skipping unreadable file {path}: {e}")
            continue
        if df.empty or "response_id" not in df.columns or "payload" not in df.columns:
            continue
        df.columns = [str(c).strip() for c in df.columns]
        loaded.append(df)
        if SNAPSHOT_COLUMN in df.columns:
            ds = pd.to_datetime(_text(df[SNAPSHOT_COLUMN]).str[:10], errors="coerce")
            first_ds.append(pd.DataFrame({"response_id": _text(df["response_id"]), "ds": ds}))
        if SUBMITTED_COLUMN in df.columns:
            sub = _text(df[SUBMITTED_COLUMN]).str[:10]
            sub = pd.to_datetime(sub.where(sub.str.match(r"^\d{4}-\d{2}-\d{2}$")), errors="coerce")
            first_sub.append(pd.DataFrame({"response_id": _text(df["response_id"]), "ds": sub}))
        rater_keys.append(_first_value(df, RATER_HALO_COLUMNS))
        rater_vals.append(_first_value(df, RATER_SRT_COLUMNS))
        job_keys.append(_first_value(df, [JOB_HALO_COLUMN]))
        job_vals.append(_first_value(df, [JOB_SRT_COLUMN]))

    def _earliest(parts):
        if not parts:
            return {}
        dates = pd.concat(parts).dropna(subset=["ds"])
        dates = dates[dates["response_id"] != ""]
        return dates.groupby("response_id")["ds"].min().dt.strftime("%Y-%m-%d").to_dict()

    first_seen = _earliest(first_ds)
    # A response's submitted_pt is one fixed instant: min() only guards against a malformed copy.
    submitted = _earliest(first_sub)
    job_map = _pair_map(pd.concat(job_keys), pd.concat(job_vals)) if job_keys else {}

    # Second pass: the cross-week consensus needs the SRT job id of every rating.
    rating_frames = []
    for df in loaded:
        job = _first_value(df, [JOB_SRT_COLUMN])
        job = job.where(job != "", _first_value(df, [JOB_HALO_COLUMN]).map(job_map).fillna(""))
        rating_frames.append(pd.DataFrame({"response_id": _text(df["response_id"]),
                                           "job_id": job, "payload": df["payload"]}))

    index = {
        "files": len(files),
        "first_seen": first_seen,
        "submitted": submitted,
        "rater_halo_to_srt": _pair_map(pd.concat(rater_keys), pd.concat(rater_vals)) if rater_keys else {},
        "job_halo_to_srt": job_map,
        "consensus": _consensus_map(rating_frames),
    }
    _INDEX_CACHE.clear()
    _INDEX_CACHE[key] = index
    return index


# --------------------------------------------------------------------------------------------
# Transform
# --------------------------------------------------------------------------------------------

def _parse_payload(raw):
    """Return the `values` dict of a payload cell, or None when it is blank/malformed."""
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        entries = json.loads(raw)["payload"]
        values = entries[0]["values"]
    except (json.JSONDecodeError, KeyError, IndexError, TypeError):
        return None
    return values if isinstance(values, dict) else None


def _norm(value):
    return str(value).strip().lower() if value is not None else ""


def _workflow_of(values):
    for workflow, labels in WORKFLOW_LABELS.items():
        if any(label in values for label in labels):
            return workflow
    return None


def adhoc_transform(df, stats, module_config):
    df.columns = [str(c).strip() for c in df.columns]
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if not any(c in df.columns for c in RATER_SRT_COLUMNS + RATER_HALO_COLUMNS):
        missing.append(f"one of {RATER_SRT_COLUMNS + RATER_HALO_COLUMNS}")
    if SUBMITTED_COLUMN not in df.columns and SNAPSHOT_COLUMN not in df.columns:
        missing.append(f"one of {[SUBMITTED_COLUMN, SNAPSHOT_COLUMN]}")
    if missing:
        stats["transform_error"] = f"missing_columns: {missing}"
        return pd.DataFrame()

    raw_file_path = module_config.get("raw_file_path")
    index = _project_index(raw_file_path) if raw_file_path else \
        {"files": 0, "first_seen": {}, "submitted": {}, "rater_halo_to_srt": {},
         "job_halo_to_srt": {}, "consensus": {}}
    stats["index_files_scanned"] = index["files"]

    df = df.copy()
    df["response_id"] = _text(df["response_id"])

    # --- rated date: own submitted_pt > submitted_pt from another project file > first-seen ds ---
    date_re = r"^\d{4}-\d{2}-\d{2}$"
    own_sub = _text(df[SUBMITTED_COLUMN]).str[:10] \
        if SUBMITTED_COLUMN in df.columns else pd.Series("", index=df.index)
    use_own = own_sub.str.match(date_re)
    idx_sub = df["response_id"].map(index["submitted"]).fillna("")
    use_idx = ~use_own & idx_sub.str.match(date_re)
    from_ds = df["response_id"].map(index["first_seen"]).fillna("")
    if SNAPSHOT_COLUMN in df.columns:  # response not indexed (e.g. no raw_file_path): own ds
        own_ds = _text(df[SNAPSHOT_COLUMN]).str[:10]
        from_ds = from_ds.where(from_ds != "", own_ds)
    df["job_date"] = own_sub.where(use_own, idx_sub.where(use_idx, from_ds))
    stats["job_date_from_submitted_pt"] = int(use_own.sum())
    stats["job_date_from_indexed_submitted_pt"] = int(use_idx.sum())
    stats["job_date_from_first_seen_ds"] = int((~use_own & ~use_idx).sum())
    df["job_date"] = df["job_date"].apply(tu.convert_tricky_date)
    stats["skipped_invalid_datetime"] = int(df["job_date"].isnull().sum())
    df = df[df["job_date"].notnull()].copy()

    # --- one row per response (cumulative exports / duplicated tabs) -------------------------
    before = len(df)
    df = df.sort_values("job_date", kind="stable").drop_duplicates(subset="response_id", keep="first")
    stats["skipped_duplicate_response"] = before - len(df)

    # --- keep only the folder's week ----------------------------------------------------------
    reporting_week = module_config.get("reporting_week")
    if reporting_week:
        content_week = tu.compute_content_week(df["job_date"])
        in_week = content_week == reporting_week
        stats["skipped_outside_reporting_week"] = int((~in_week).sum())
        if (~in_week).any():
            stats["rows_outside_reporting_week_by_week"] = \
                content_week[~in_week].value_counts().sort_index().to_dict()
        df = df[in_week].copy()
        if df.empty:
            stats["transform_error"] = "no_rows_in_reporting_week"
            return pd.DataFrame()

    # --- ids: SRT rater / SRT job, HALO ids mapped through the project index -------------------
    rater = _first_value(df, RATER_SRT_COLUMNS)
    halo_rater = _first_value(df, RATER_HALO_COLUMNS)
    need_map = (rater == "") & (halo_rater != "")
    # DSL module_config.halo_rater_map {halo_id: srt_id} completes/overrides the pairs seen in
    # the files (raters who only ever appear with their HALO id in our exports).
    rater_map = dict(index["rater_halo_to_srt"])
    rater_map.update({str(k).strip(): str(v).strip()
                      for k, v in (module_config.get("halo_rater_map") or {}).items()})
    rater = rater.where(~need_map, halo_rater.map(rater_map).fillna(""))
    stats["rater_id_mapped_from_halo"] = int((need_map & (rater != "")).sum())
    stats["skipped_unmapped_halo_rater"] = int((need_map & (rater == "")).sum())
    df["rater_id"] = rater

    job = _first_value(df, [JOB_SRT_COLUMN])
    halo_job = _first_value(df, [JOB_HALO_COLUMN])
    need_job = (job == "") & (halo_job != "")
    job = job.where(~need_job, halo_job.map(index["job_halo_to_srt"]).fillna(""))
    stats["job_id_mapped_from_halo"] = int((need_job & (job != "")).sum())
    df["job_id"] = job

    blank_ids = (df["rater_id"] == "") | (df["job_id"] == "")
    stats["skipped_missing_srt_id"] = int(blank_ids.sum()) - stats["skipped_unmapped_halo_rater"]
    df = df[~blank_ids].copy()

    df["rating_queue_id"] = df["srt_queue_id"] if "srt_queue_id" in df.columns else pd.NA
    df["rating_queue_name"] = df["srt_queue_name"] if "srt_queue_name" in df.columns else pd.NA
    # `queue_name` is the production workflow (clean_prod, noisy_prod, ...): kept as reference.
    workflow = _text(df["queue_name"]) if "queue_name" in df.columns \
        else pd.Series("", index=df.index)
    df["audit_queue_name"] = workflow.where(workflow != "", "default_workflow")

    df = tu.apply_id_checks(df, stats, ["job_id", "rater_id"])
    if df.empty:
        stats["transform_error"] = "df_empty_after_filtering"
        return pd.DataFrame()

    # --- payload -> answers -------------------------------------------------------------------
    values = df["payload"].apply(_parse_payload)
    no_payload = values.isnull()
    stats["skipped_missing_payload"] = int(no_payload.sum())
    df, values = df[~no_payload].copy(), values[~no_payload]

    reviewable = values.apply(lambda v: _norm(v.get(REVIEWABLE_FIELD)) == REVIEWABLE_OK).astype(bool)
    stats["skipped_not_reviewable"] = int((~reviewable).sum())
    df, values = df[reviewable].copy(), values[reviewable]

    # Only ratings with a human speaker are scored (and vote in the consensus).
    speaker = values.apply(lambda v: _norm(v.get(SPEAKER_FIELD)) == SPEAKER_OK).astype(bool)
    stats["skipped_no_human_speaker"] = int((~speaker).sum())
    df, values = df[speaker].copy(), values[speaker]

    wf = values.apply(_workflow_of).astype(object)
    stats["skipped_no_scored_dimension"] = int(wf.isnull().sum())
    df, values, wf = df[wf.notnull()].copy(), values[wf.notnull()], wf[wf.notnull()]
    stats["ratings_by_workflow"] = {str(k): int(v) for k, v in wf.value_counts().items()}

    # --- unpivot to one row per (job, rater, label) -------------------------------------------
    base_cols = ["audit_queue_name", "rating_queue_id", "rating_queue_name", "job_date", "job_id", "rater_id"]
    out = []
    unknown, blank = {}, 0
    for workflow_name, labels in WORKFLOW_LABELS.items():
        in_wf = wf == workflow_name
        for label, weight in labels.items():
            raw = values[in_wf].apply(lambda v: _norm(v.get(label)))
            resp = raw.map(SCALE)
            is_blank = raw == ""
            blank += int(is_blank.sum())
            bad = resp.isnull() & ~is_blank
            for v in raw[bad].unique():
                unknown[f"{label}={v}"] = int((raw[bad] == v).sum())
            keep = resp.notnull()
            part = df.loc[keep[keep].index, base_cols].copy()
            part["parent_label"] = label
            part["rater_response"] = resp[keep]
            part["weight"] = weight
            # Cross-week consensus (DSL consensus_rule "precomputed" reads it from here).
            part["auditor_response"] = [index["consensus"].get((j, label))
                                        for j in part["job_id"].astype(str)]
            out.append(part)

    missing_consensus = sum(int(p["auditor_response"].isnull().sum()) for p in out)
    stats["labels_without_consensus"] = missing_consensus
    if missing_consensus:
        logger.warning(f"{missing_consensus} Melody label row(s) have no precomputed consensus")
    stats["skipped_blank_label_value"] = blank
    stats["discarded_unknown_label_value"] = int(sum(unknown.values()))
    if unknown:
        stats["unknown_label_values"] = unknown
        logger.warning(f"Out-of-vocabulary label values dropped: {unknown}")

    if not out or all(p.empty for p in out):
        stats["transform_error"] = "df_empty_after_filtering"
        return pd.DataFrame()

    df = pd.concat(out, ignore_index=True)
    stats["rows_final"] = len(df)
    return df


def transform(df, project_metadata):
    stats = {"etl_module": "ADHOC-a01iM0000038A0TQAU"}
    stats["rows_before_transformation"] = len(df)
    module_config = (project_metadata.get("project_config") or {}).get("module_config") or {}
    df = adhoc_transform(df, stats, module_config)
    stats["rows_after_transformation"] = len(df)
    return df, stats
