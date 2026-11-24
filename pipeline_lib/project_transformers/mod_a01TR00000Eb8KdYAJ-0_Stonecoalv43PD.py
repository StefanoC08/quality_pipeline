"""AGGREGATE reshape module for Restricted Topics Classification V4 3PD (a01TR00000Eb8KdYAJ).

Source: weekly "RTC ... WoW ... .xlsx" workbook (tab "Data", see module_config.sheet_name),
one row per (job, contributor) golden-set evaluation. Each row carries a confusion-matrix
classification against the auditor-modified label (mTP/mFP/mTN/mFN), a real rating queue
(`queue_name`) and a rater/auditor pair - there is no further per-label breakdown to
aggregate. This project declares a single `source_grains` entry, "contributor" - the
"objective"/"workflow"/"project" QL levels are derived in cascade by the QL engine from
it; `smr-workflow` / `smr-rater-label` / `uqv2-quality-rater` (the pre-QL legacy levels)
are gone with no replacement.

Scoring is binary accuracy off the confusion matrix (NOT the source's
orig_category_match_rate, which is deliberately ignored): a job scores 100% when it is
TP or TN, 0% when FP or FN, so the rolled-up accuracy is (TPs + TNs) / (TPs + TNs + FPs +
FNs). The masterfile's project metric for this project is "Accuracy" (base "audit"), so
score == accuracy here.

`jobs_total`/`jobs_correct` in the emitted contributor rows are therefore the CONFUSION
counters (tp+fp+tn+fn / tp+tn), not a raw job/row count - `jobs_distinct` (row count,
purely informative) is a separate field. This matters beyond this row: at objective/
workflow rollup, `preaggregated_engine._recompute_metric_panel()` recomputes score_job as
SUM(jobs_correct)/SUM(jobs_total) from the summed counters - it never reads this row's own
`accuracy`/`score` back. Feeding it the row count instead of the confusion total would
silently desync the rolled-up score from (TPs+TNs)/(TPs+TNs+FPs+FNs) whenever a row has no
confusion classification at all (all four mTP/mFP/mTN/mFN zero, so confusion_total < row
count) - fixed 2026-08 after exactly that divergence showed up in ql-workflow/ql-objective.

The reporting week is defined exclusively by the raw-data `WE yyyy.mm.dd` folder and is
passed in as `weekdatestr`. The workbook's `WC` column is deliberately ignored: it can be
stale or inconsistent with the export/folder date, and must neither filter rows nor
override the reporting week assigned to the output.

Contributor grain (this module's only output) is ONE ROW PER RATER, matching
level_contributor.sql exactly: its GROUP BY is (pipeline_project_id, reporting_week,
rater_id) only - market is not part of the key, it is a MAX()'d attribute.
`queue_name` is this source's real rating queue, so the Falcon market resolver
(market_resolution, 2026-11 - Mercury deprecated) runs per (rater_id, queue_name) row:
the rater's roster rows decide, the queue disambiguates. A rater who worked multiple
queues that resolve to different markets is not split into multiple contributor rows:
their confusion counts are summed across all of their rows regardless of market, and the
reported market is the MAX() of the per-row resolved markets - preferring resolved ones
over 'UNMAPPED' (which would otherwise win the string MAX). The objective grain
downstream is keyed by that market; project_objective_id/name are INFORMATIONAL only (the
PO of the rater's roster row in that market, 'UNMAPPED' when absent/ambiguous), and the
target is the market's (market_resolution.lookup_market_targets).
"""

import numpy as np
import pandas as pd

import pipeline_lib.lookups.market_resolution as market_resolution

WORKFLOW_COLUMN = "queue_name"  # this source's real rating queue - the market resolver's signal
RATER_COLUMN = "contrib_id"
AUDITOR_COLUMN = "auditor_id"
TP_COLUMN, FP_COLUMN, TN_COLUMN, FN_COLUMN = "mTP", "mFP", "mTN", "mFN"

# Exact output column order - must match pipeline_lib/sql/levels/level_contributor.sql
# column-for-column (project_name/segment_name are injected centrally by
# ql_sync.write_ql_table, never emitted here).
CONTRIBUTOR_COLUMNS = [
    "mercury_project_id", "segment", "pipeline_project_id", "reporting_week", "rater_id",
    "project_objective_id", "project_objective_name", "market", "market_overridden",
    "jobs_distinct", "auditors_distinct", "audit_queues_distinct", "rating_queues_distinct",
    "labels_total", "labels_correct", "tp", "fp", "tn", "fn", "labels_exact", "labels_relative",
    "weight_total", "weight_correct", "jobs_total", "jobs_correct",
    "score", "accuracy", "precision", "recall", "f1", "exact_agreement", "relative_agreement",
    "project_objective_target", "is_above_target",
    "pipeline_base", "pipeline_metric",
]


def _prepare(combined_df, weekdatestr):
    # The folder-derived weekdatestr is authoritative. Do not inspect or filter on WC:
    # upstream workbooks have arrived with a stale WC even though their WE folder and
    # filename correctly identify the reporting period.
    df = combined_df.copy()

    df[RATER_COLUMN] = df[RATER_COLUMN].astype(str)
    df[AUDITOR_COLUMN] = df[AUDITOR_COLUMN].astype(str)
    for col in (TP_COLUMN, FP_COLUMN, TN_COLUMN, FN_COLUMN):
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)
    return df


def _f1_precision_recall(tp, fp, fn):
    f1 = np.nan if (tp + fp + fn) == 0 else (2 * tp) / ((2 * tp) + fp + fn)
    precision = np.nan if (tp + fp) == 0 else tp / (tp + fp)
    recall = np.nan if (tp + fn) == 0 else tp / (tp + fn)
    return f1, precision, recall


def _identity_columns(weekdatestr, project_metadata):
    return {
        "mercury_project_id": project_metadata["mercury_project_id"],
        "segment": str(project_metadata["pipeline_segment"]),
        "pipeline_project_id": project_metadata["project_id"],
        "reporting_week": weekdatestr,
        "pipeline_base": project_metadata.get("project_base"),
        "pipeline_metric": project_metadata.get("project_metric"),
    }


def _generate_contributor(combined_df, weekdatestr, project_metadata):
    project_id = project_metadata["project_id"]
    df = _prepare(combined_df, weekdatestr)
    if df.empty:
        return pd.DataFrame(columns=CONTRIBUTOR_COLUMNS)

    resolver = market_resolution.get_resolver(project_id)

    # Resolve once per distinct (rater, queue) pair - resolve() memoises internally
    # anyway, but this keeps the row-wise assignment below a plain dict lookup.
    pairs = df[[RATER_COLUMN, WORKFLOW_COLUMN]].drop_duplicates()
    resolved = {
        (rater, queue): resolver.resolve(rater, queue_name=queue)
        for rater, queue in pairs.itertuples(index=False, name=None)
    }
    df["_market"] = [
        resolved[(r, q)][0] for r, q in zip(df[RATER_COLUMN], df[WORKFLOW_COLUMN])
    ]
    targets, _sources = market_resolution.lookup_market_targets(
        [project_id], (project_metadata.get("project_config") or {}).get("objective_targets"),
        markets=set(df["_market"]),
        as_of=pd.to_datetime(weekdatestr, errors="coerce"))

    identity = _identity_columns(weekdatestr, project_metadata)

    rows = []
    for rater_id, g in df.groupby(RATER_COLUMN):
        tp = float(g[TP_COLUMN].sum())
        fp = float(g[FP_COLUMN].sum())
        tn = float(g[TN_COLUMN].sum())
        fn = float(g[FN_COLUMN].sum())
        # No real job-id column in this source, but each row already IS one job audit
        # (one golden-set evaluation), so the row count is an exact job count for this
        # rater this week, not an approximation. Kept ONLY for jobs_distinct (an
        # informative count) - it is NOT used as the scoring denominator below, because
        # a row with no mTP/mFP/mTN/mFN classification at all (all four zero) still
        # counts here but carries no confusion signal.
        jobs_distinct_count = len(g)
        jobs_correct = int(tp + tn)
        confusion_total = tp + fp + tn + fn
        accuracy = (jobs_correct / confusion_total) if confusion_total else np.nan
        f1, precision, recall = _f1_precision_recall(tp, fp, fn)

        # Contributor grain is one row per rater (see level_contributor.sql: GROUP BY is
        # pipeline_project_id/reporting_week/rater_id only - market is MAX()'d in, not
        # part of the key). Sum confusion counts across all of the rater's rows
        # regardless of resolved market, and report the MAX() of the per-row resolved
        # markets (resolved ones before 'UNMAPPED') as the row's market.
        resolved_markets = g.loc[g["_market"] != market_resolution.UNMAPPED, "_market"]
        market = resolved_markets.max() if len(resolved_markets) else market_resolution.UNMAPPED
        po_id, po_name = resolver.roster_objective(rater_id, market)
        obj_id = po_id or market_resolution.UNMAPPED
        obj_name = (po_name or pd.NA) if po_id else market_resolution.UNMAPPED
        target = targets.get(market)
        score = accuracy
        is_above_target = (
            score >= target if target is not None and pd.notna(score) else pd.NA
        )

        row = dict(identity)
        row.update({
            "rater_id": str(rater_id),
            "project_objective_id": obj_id,
            "project_objective_name": obj_name,
            # No market column in this source: resolved on the Falcon roster above.
            # project_objective_id/name are informational only.
            "market": market,
            "market_overridden": False,
            "jobs_distinct": jobs_distinct_count,
            "auditors_distinct": g[AUDITOR_COLUMN].nunique(),
            # WORKFLOW_COLUMN (queue_name) is used above as the RATING queue signal -
            # there is no separate audit-queue column in this source.
            "audit_queues_distinct": pd.NA,
            "rating_queues_distinct": g[WORKFLOW_COLUMN].nunique(),
            # One classification per job == one label (2026-09): labels_total is the
            # confusion total and labels_correct = TP + TN, so labels_correct/labels_total
            # is the very same accuracy as jobs_correct/jobs_total (both counters pairs
            # are the confusion matrix read two ways; no separate per-label data exists).
            "labels_total": confusion_total,
            "labels_correct": jobs_correct,
            "tp": tp, "fp": fp, "tn": tn, "fn": fn,
            "labels_exact": pd.NA,
            "labels_relative": pd.NA,
            "weight_total": pd.NA,
            "weight_correct": pd.NA,
            # jobs_total/jobs_correct are the CONFUSION-consistent scoring counters
            # (confusion_total / tp+tn), NOT jobs_distinct's raw row count - this is
            # what makes SUM(jobs_correct)/SUM(jobs_total) at objective/workflow
            # rollup (preaggregated_engine._recompute_metric_panel(), which recomputes
            # score_job from these two summed counters, never from this row's own
            # `accuracy`) stay algebraically identical to (TP+TN)/(TP+TN+FP+FN). Using
            # jobs_distinct's row count here instead would silently diverge from that
            # formula at every level coarser than contributor whenever a row carries no
            # confusion classification at all (confusion_total < row count).
            "jobs_total": confusion_total,
            "jobs_correct": jobs_correct,
            "score": score,
            "accuracy": accuracy,
            "precision": precision,
            "recall": recall,
            "f1": f1,
            # No label-level breakdown in this source - exact/relative agreement need
            # one, so they stay NA (not 0).
            "exact_agreement": pd.NA,
            "relative_agreement": pd.NA,
            "project_objective_target": target if target is not None else pd.NA,
            "is_above_target": is_above_target,
        })
        rows.append(row)

    return pd.DataFrame(rows).reindex(columns=CONTRIBUTOR_COLUMNS)


def generate_report(level, combined_df, weekdatestr, project_metadata):
    if level == "contributor":
        return _generate_contributor(combined_df, weekdatestr, project_metadata)
    raise NotImplementedError(
        f"AGGREGATE level '{level}' is not produced by this module for "
        f"{project_metadata.get('project_id')}; only 'contributor' is a source grain "
        "here - 'objective'/'workflow'/'project' are derived by the QL engine."
    )
