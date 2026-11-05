# Project a01iM0000038A0TQAU — Falcon MF Audio (Melody), FOB-571
#
# Multi-review ordinal (base `ordm`) with PLURALITY consensus (DSL `consensus_rule: plurality`).
# Source: a HALO/SRT export, one row per (job, rater) response, the rater's answers sit in a JSON
# `payload` cell: {"type":"TAGGING","role":"RESULT","payload":[{"values":{<field>: <answer>}}]}.
#
# Scored fields (ticket FOB-571):
#   audio_quality     Excellent/Good/Fair/Poor — ordinal, agrees when within +/-1 of the consensus.
#                     Encoded 4/3/2/1 so fact_ordm.sql's TRY_CAST(... AS INTEGER) can apply the +/-1.
#   one_human_speaker Yes/No — exact match only. Deliberately left as the strings "Yes"/"No":
#                     encoding it 1/0 would make the opposite answer look "within +/-1".
# audio_reviewable is NOT a label: it only gates eligibility. A rater who could not review the audio
# (`content_unavailable`, with the other fields empty) has no scorable answer, so that rater's row is
# dropped; the other raters of the same job keep their rows.
#
# The export repeats every response once per `ds` partition (same response_id in both days of the
# week), so rows are deduplicated on response_id before anything else.

import json
import os

import pandas as pd
import pipeline_lib.pipeline_utils as pu
from pipeline_lib.project_transformers import transformer_utils as tu

import logging
logger = logging.getLogger(__name__)


COLUMN_MAP = {
    "srt_job_id":        "job_id",
    "srt_annotator_id":  "rater_id",
    "srt_queue_id":      "rating_queue_id",
    "srt_queue_name":    "rating_queue_name",
}

# Rated date: the Nov-2026 export carries `submitted_pt` ("YYYY-MM-DD HH:MM:SS.mmm America/Los_Angeles",
# the day the job was actually rated, PT); the older export only had the `ds` partition date.
DATE_COLUMNS = ["submitted_pt", "ds"]

# rater_id is ALWAYS the SRT id. The HALO-only `annotator_id` is deliberately NOT accepted as a
# fallback: it would silently change every rater's identity versus previous weeks.
REQUIRED_COLUMNS = ["srt_job_id", "srt_annotator_id", "response_id", "payload"]

REVIEWABLE_FIELD = "audio_reviewable"
REVIEWABLE_OK    = "yes"

AUDIO_QUALITY_SCALE = {"poor": "1", "fair": "2", "good": "3", "excellent": "4"}
SPEAKER_VALUES      = {"yes": "Yes", "no": "No"}

# label name -> normaliser (returns the canonical response, or None when out of vocabulary)
LABELS = {
    "audio_quality":     lambda v: AUDIO_QUALITY_SCALE.get(v),
    "one_human_speaker": lambda v: SPEAKER_VALUES.get(v),
}


def load_source(file_path):
    """Load Melody exports, selecting the production sheet when a workbook has many tabs."""
    if os.path.splitext(file_path)[1].lower() not in (".xlsx", ".xls"):
        return pu.load_df_from_filepath(file_path)

    with pd.ExcelFile(file_path, engine="openpyxl") as workbook:
        sheets = workbook.sheet_names
        if len(sheets) == 1:
            selected = [sheets[0]]
        else:
            # One tab per production workflow (e.g. noisy_prod, spk_clean_prod); training tabs
            # (no "prod" in the name) are ignored. All production tabs are read and concatenated.
            selected = [name for name in sheets if "prod" in name.casefold()]
            if not selected:
                raise ValueError(
                    "Melody workbook has multiple sheets but none contains 'prod' "
                    f"(case-insensitive): {sheets}"
                )

        logger.info(f"Loading Melody source sheet(s) {selected}")
        frames = []
        for name in selected:
            frame = pd.read_excel(workbook, sheet_name=name, dtype=str, keep_default_na=False)
            # A tab named after its workflow supplies queue_name when the column is absent.
            if "queue_name" not in frame.columns and len(selected) > 1:
                frame["queue_name"] = name
            frames.append(frame)
        return pd.concat(frames, ignore_index=True) if len(frames) > 1 else frames[0]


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


def adhoc_transform(df, stats):
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    date_col = next((c for c in DATE_COLUMNS if c in df.columns), None)
    if date_col is None:
        missing.append(f"one of {DATE_COLUMNS}")
    if missing:
        stats["transform_error"] = f"missing_columns: {missing}"
        return pd.DataFrame()
    stats["job_date_source_column"] = date_col

    # Same response exported once per ds partition.
    before = len(df)
    df = df.drop_duplicates(subset="response_id", keep="first").copy()
    stats["skipped_duplicate_response"] = before - len(df)

    df["job_date"] = df[date_col]
    df.rename(columns=COLUMN_MAP, inplace=True)
    if "rating_queue_name" not in df.columns:
        df["rating_queue_name"] = pd.NA
    if "rating_queue_id" not in df.columns:
        df["rating_queue_id"] = pd.NA
    # `queue_name` is the production workflow (noisy_prod, spk_clean_prod, ...): kept as reference.
    if "queue_name" in df.columns:
        workflow = df["queue_name"].astype(str).str.strip()
        df["audit_queue_name"] = workflow.where(workflow != "", "default_workflow")
    else:
        df["audit_queue_name"] = "default_workflow"

    df["job_date"] = df["job_date"].apply(tu.convert_tricky_date)
    stats["skipped_invalid_datetime"] = int(df["job_date"].isnull().sum())
    df = df[df["job_date"].notnull()].copy()

    df = tu.apply_id_checks(df, stats, ["job_id", "rater_id"])

    # Payload -> one dict of answers per row.
    values = df["payload"].apply(_parse_payload)
    no_payload = values.isnull()
    stats["skipped_missing_payload"] = int(no_payload.sum())
    df, values = df[~no_payload].copy(), values[~no_payload]

    # Eligibility gate: audio_reviewable must be "Yes" for the rater's answers to count.
    reviewable = values.apply(lambda v: _norm(v.get(REVIEWABLE_FIELD)) == REVIEWABLE_OK)
    stats["skipped_not_reviewable"] = int((~reviewable).sum())
    df, values = df[reviewable].copy(), values[reviewable]

    # Unpivot to one row per (job, rater, label).
    base_cols = ["audit_queue_name", "rating_queue_id", "rating_queue_name", "job_date", "job_id", "rater_id"]
    out = []
    unknown, blank = {}, 0
    for label, normalise in LABELS.items():
        raw = values.apply(lambda v: _norm(v.get(label)))
        resp = raw.map(normalise)
        is_blank = raw == ""
        blank += int(is_blank.sum())
        bad = resp.isnull() & ~is_blank
        for v in raw[bad].unique():
            unknown[f"{label}={v}"] = int((raw[bad] == v).sum())
        part = df.loc[resp.notnull(), base_cols].copy()
        part["parent_label"] = label
        part["rater_response"] = resp[resp.notnull()]
        out.append(part)

    stats["skipped_blank_label_value"] = blank
    stats["discarded_unknown_label_value"] = int(sum(unknown.values()))
    if unknown:
        stats["unknown_label_values"] = unknown
        logger.warning(f"Out-of-vocabulary label values dropped: {unknown}")

    if not out or all(p.empty for p in out):
        stats["transform_error"] = "df_empty_after_filtering"
        return pd.DataFrame()

    df = pd.concat(out, ignore_index=True)
    df["weight"] = 1.0
    stats["rows_final"] = len(df)
    return df


def transform(df, project_metadata):
    stats = {"etl_module": "ADHOC-a01iM0000038A0TQAU"}
    stats["rows_before_transformation"] = len(df)
    df = adhoc_transform(df, stats)
    stats["rows_after_transformation"] = len(df)
    return df, stats
