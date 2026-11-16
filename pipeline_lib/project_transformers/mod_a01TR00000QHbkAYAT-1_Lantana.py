# Project a01TR00000QHbkAYAT-1 — Lantana (LLM for Ad Classification), segment "Spot Check" (FOB-669).
#
# Source: the weekly blind Spot-Check Workbooks built by the auditors' parse_data.py ->
# greedy_rank.py -> build_workbook.py script, one per market group and week:
#   LLM_for_Ads_EN-US_Spot_Check_Workbook_WE_<MMDD>.xlsx   (EN-US only, no Market column)
#   LLM_for_Ads_NonEN_Spot_Check_Workbook_WE_<MMDD>.xlsx   (DE/ES/FR/IN/IT[/PL], Market per job)
# Each job is audited ONCE, blind, on 21 questions; the single audit is cross-applied against
# every contributor who reviewed that job. The 'CROSS-APPLIED SCORES' sheet is the granular
# fact: one row per (job, contributor) with Contributor Qn / Auditor Qn / Eval Qn
# (Match | Differ | '---') for n = 1..21. No Gold Standard is involved anywhere.
#
# Mapping onto the eval table (base 'audit'):
#   one eval row per (job, contributor, question) whose Eval is Match/Differ
#   label            = "Q<nn> <question text>" from the JOB AUDIT ENTRY header ("(!)"/"flagged"
#                      markers stripped so the label stays stable when a flag is lifted)
#   is_correct       = Eval == "Match"
#   rater/auditor_response = the Yes/No/Unsure answers
# Unscored answers ('---': audit not complete, auditor-rejected job, blank side) are excluded,
# exactly like the WBR Market Accuracy Log ("Unscored answers are excluded from N"). With base
# 'audit' and no job override, score = SUM(correct answers) / SUM(scored answers) at every level -
# the same pooled, volume-weighted "% Correct" the PM's WBR log computes per market/question.
# The six LOW-CONFIDENCE questions (Q4, Q5, Q12, Q19, Q20, Q21 in WE 1106) are kept, as in the
# WBR log, so the two figures reconcile; they can be filtered by label downstream.
#
# Market: the spot-check market is the market of the JOB (JOB QUEUE 'Market', EN-US workbook =
# EN-US). It is handed to the objective resolver as the rating queue name of that market's
# production queue (MARKET_QUEUE below), so a contributor with assignments in several markets
# resolves to the market of the job they were audited on (resolver rule contributor_queue).
# An unknown queue name only loses the hint - the contributor rule still applies.

import os
import re

import pandas as pd

from pipeline_lib.project_transformers import transformer_utils as tu

import logging
logger = logging.getLogger(__name__)


ETL_MODULE = "ADHOC-a01TR00000QHbkAYAT-1"

SHEET_SCORES = "CROSS-APPLIED SCORES"
SHEET_QUEUE = "JOB QUEUE"
SHEET_ENTRY = "JOB AUDIT ENTRY"

COL_JOB = "Job ID"
COL_RATER = "Contributor ID"
COL_DATE = "Review Timestamp"
COL_AUDITOR = "Auditor (from Entry)"
COL_COMPLETE = "Entry Complete?"

# Internal columns added by load_source (prefixed so they can't clash with a sheet column).
COL_MARKET = "_job_market"
COL_REJECTED = "_job_rejected"
COL_KIND = "_workbook_kind"
COL_QTEXT = "_q_text_"   # + question number

EVAL_MATCH = "Match"
EVAL_DIFFER = "Differ"

# Job market code (JOB QUEUE 'Market') -> Mercury production rating queue (cache table
# queue_objective). EN-US jobs run in the "[external]" queue.
QUEUE_PREFIX = "fb_llm for ad classification - llm for ad classification v4 - production"
MARKET_QUEUE = {
    "EN-US": f"{QUEUE_PREFIX} [external]",
    "DE": f"{QUEUE_PREFIX} [de]",
    "ES": f"{QUEUE_PREFIX} [es]",
    "FR": f"{QUEUE_PREFIX} [fr]",
    "IN": f"{QUEUE_PREFIX} [in]",
    "ID": f"{QUEUE_PREFIX} [in]",
    "IT": f"{QUEUE_PREFIX} [it]",
    "PL": f"{QUEUE_PREFIX} [pl]",
}

_Q_HEADER = re.compile(r"^Q(\d{1,2})\b\s*(.*)$")
_EVAL_COL = re.compile(r"^Eval Q(\d{1,2})$")


# --------------------------------------------------------------------------------------------
# Loading
# --------------------------------------------------------------------------------------------

def _norm_header(value):
    """Header cells wrap onto two lines in the real workbooks ('Review\\nTimestamp',
    'Eval\\nQ1'): collapse every whitespace run to a single space."""
    return re.sub(r"\s+", " ", str(value)).strip()


def _read_sheet(xls, sheet, required):
    """Read `sheet` with its header on the first row that contains every `required` label
    (the workbooks carry 1-3 title/legend rows above the real header)."""
    raw = pd.read_excel(xls, sheet_name=sheet, header=None, dtype=object)
    for idx in range(min(len(raw), 15)):
        values = [_norm_header(v) for v in raw.iloc[idx].tolist()]
        if all(r in values for r in required):
            header = [_norm_header(v) if pd.notna(v) else f"_unnamed_{i}" for i, v in enumerate(raw.iloc[idx].tolist())]
            body = raw.iloc[idx + 1:].copy()
            body.columns = header
            return body.reset_index(drop=True)
    raise ValueError(f"Sheet '{sheet}': header row with {required} not found")


def _clean_question_text(text):
    """'(!) Template Placeholders Free' / 'Domain Match (Q12 - flagged, see notes)' -> plain text."""
    text = re.sub(r"\(\s*!\s*\)", " ", text)
    text = re.sub(r"\([^)]*flagged[^)]*\)", " ", text, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", text).strip()


def _norm_id(value):
    """Job/contributor ids may come back as text or as numbers: never as scientific notation."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return pd.NA
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if value.is_integer():
            if abs(value) > 2 ** 53:
                logger.warning(f"Id {value!r} stored as a float above 2^53: last digits may be lost")
            return str(int(value))
        return str(value)
    text = str(value).strip().strip("'").strip()
    return text if text else pd.NA


def load_source(file_path):
    """Read the CROSS-APPLIED SCORES fact and enrich it with the job market, the auditor's
    'Is Rejected?' flag and the question texts from the other two sheets."""
    with pd.ExcelFile(file_path) as xls:
        if SHEET_SCORES not in xls.sheet_names:
            raise ValueError(f"'{SHEET_SCORES}' sheet not found in {os.path.basename(file_path)} "
                             f"(sheets: {xls.sheet_names})")
        scores = _read_sheet(xls, SHEET_SCORES, [COL_JOB, COL_RATER])
        queue = _read_sheet(xls, SHEET_QUEUE, [COL_JOB, "Rank"]) if SHEET_QUEUE in xls.sheet_names else None
        entry = _read_sheet(xls, SHEET_ENTRY, [COL_JOB]) if SHEET_ENTRY in xls.sheet_names else None

    scores = scores[scores[COL_JOB].notna() & scores[COL_RATER].notna()].copy()
    scores[COL_JOB] = scores[COL_JOB].map(_norm_id).astype("string")
    scores[COL_RATER] = scores[COL_RATER].map(_norm_id).astype("string")

    # Market of the job: the Non-EN workbook has a Market column on JOB QUEUE, the EN-US one
    # has none (every job is EN-US).
    if queue is not None and "Market" in queue.columns:
        kind = "Non-EN"
        queue = queue[queue[COL_JOB].notna()]
        job_market = dict(zip(queue[COL_JOB].map(_norm_id),
                              queue["Market"].astype("string").str.strip().str.upper()))
        scores[COL_MARKET] = scores[COL_JOB].map(job_market).astype("string")
    else:
        kind = "EN-US"
        scores[COL_MARKET] = "EN-US"
    scores[COL_KIND] = kind

    # Auditor-rejected jobs (their answers are blank -> '---'): kept only as a counter.
    rejected_col = None
    if entry is not None:
        rejected_col = next((c for c in entry.columns if "is rejected" in c.lower()), None)
    if rejected_col:
        flags = entry[entry[COL_JOB].notna()]
        rejected = set(flags.loc[flags[rejected_col].astype(str).str.strip().str.lower() == "yes", COL_JOB].map(_norm_id))
        scores[COL_REJECTED] = scores[COL_JOB].isin(rejected)
    else:
        scores[COL_REJECTED] = False

    # Question texts from the JOB AUDIT ENTRY header ("Q1 Product Match", "Q4 (!) ...").
    if entry is not None:
        for col in entry.columns:
            m = _Q_HEADER.match(col)
            if m and m.group(2):
                scores[f"{COL_QTEXT}{int(m.group(1))}"] = _clean_question_text(m.group(2))

    return scores.reset_index(drop=True)


# --------------------------------------------------------------------------------------------
# Transform
# --------------------------------------------------------------------------------------------

def _label(df, n):
    text_col = f"{COL_QTEXT}{n}"
    text = df[text_col].dropna().astype(str).iloc[0] if text_col in df.columns and df[text_col].notna().any() else ""
    return f"Q{n:02d} {text}".strip()


def adhoc_transform(df, stats):
    questions = sorted(int(m.group(1)) for m in (_EVAL_COL.match(c) for c in df.columns) if m)
    required = [COL_JOB, COL_RATER, COL_DATE, COL_AUDITOR, COL_COMPLETE]
    missing = [c for c in required if c not in df.columns]
    missing += [f"{side} Q{n}" for n in questions for side in ("Contributor", "Auditor") if f"{side} Q{n}" not in df.columns]
    if missing or not questions:
        stats["transform_error"] = f"missing_columns: {missing or ['Eval Q*']}"
        return pd.DataFrame()
    stats["questions"] = len(questions)
    stats["workbook_kind"] = str(df[COL_KIND].iloc[0]) if COL_KIND in df.columns and len(df) else None

    # Audit not entered yet: every Eval is '---', nothing to score for this (job, contributor).
    complete = df[COL_COMPLETE].astype(str).str.strip().str.lower() == "yes"
    stats["skipped_audit_not_complete"] = int((~complete).sum())
    df = df[complete].copy()

    # Auditor judged the job should have been rejected: no answers to compare (all '---').
    rejected = df[COL_REJECTED].fillna(False).astype(bool) if COL_REJECTED in df.columns else pd.Series(False, index=df.index)
    stats["skipped_auditor_rejected_job"] = int(rejected.sum())
    stats["auditor_rejected_jobs"] = int(df.loc[rejected, COL_JOB].nunique())
    df = df[~rejected].copy()

    df["job_date"] = df[COL_DATE].apply(tu.convert_tricky_date)
    stats["skipped_invalid_datetime"] = int(df["job_date"].isnull().sum())
    df = df[df["job_date"].notnull()].copy()

    df = df.rename(columns={COL_JOB: "job_id", COL_RATER: "rater_id"})
    df["auditor_id"] = df[COL_AUDITOR].astype("string").str.strip()
    blank_auditor = df["auditor_id"].isna() | (df["auditor_id"] == "")
    stats["skipped_missing_auditor"] = int(blank_auditor.sum())
    df = df[~blank_auditor].copy()
    # auditor_id is a first name, not an id: only job/contributor ids go through the check.
    df = tu.apply_id_checks(df, stats, ["job_id", "rater_id"])

    market = df[COL_MARKET].astype("string") if COL_MARKET in df.columns else pd.Series(pd.NA, index=df.index, dtype="string")
    unknown_market = market.notna() & ~market.isin(list(MARKET_QUEUE))
    if unknown_market.any():
        stats["unknown_job_market_values"] = sorted(market[unknown_market].unique().tolist())
        logger.warning(f"Unknown job market codes (no queue hint): {stats['unknown_job_market_values']}")
    df["rating_queue_name"] = market.map(MARKET_QUEUE).astype("string")
    stats["job_markets"] = {str(k): int(v) for k, v in market.value_counts(dropna=False).items()}
    df["audit_queue_name"] = f"Spot Check {stats['workbook_kind'] or ''}".strip()

    base_cols = ["audit_queue_name", "rating_queue_name", "job_date", "job_id", "rater_id", "auditor_id"]
    parts = []
    unscored = 0
    for n in questions:
        part = df[base_cols].copy()
        part["parent_label"] = _label(df, n)
        part["rater_response"] = df[f"Contributor Q{n}"].astype("string").str.strip()
        part["auditor_response"] = df[f"Auditor Q{n}"].astype("string").str.strip()
        verdict = df[f"Eval Q{n}"].astype("string").str.strip()
        scored = verdict.isin([EVAL_MATCH, EVAL_DIFFER])
        unscored += int((~scored).sum())
        part["is_correct"] = (verdict == EVAL_MATCH).astype("boolean")
        parts.append(part[scored.fillna(False)])

    out = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
    # Answer-level counters (the frame is unpivoted: rows_final counts answers, not rows).
    stats["answers_unscored"] = unscored
    stats["answers_scored"] = int(len(out))
    if out.empty:
        stats["transform_error"] = "no_scored_answers"
        return out

    out["is_label_binary"] = False   # Yes / No / Unsure
    out["weight"] = 1.0
    stats["answers_correct"] = int(out["is_correct"].sum())
    stats["contributors"] = int(out["rater_id"].nunique())
    stats["jobs"] = int(out["job_id"].nunique())
    stats["rows_final"] = len(out)
    return out


def transform(df, project_metadata):
    stats = {"etl_module": ETL_MODULE, "rows_before_transformation": len(df)}
    out = adhoc_transform(df, stats)
    stats["rows_after_transformation"] = len(out)
    return out, stats
