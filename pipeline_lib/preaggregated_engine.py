"""PREAGGREGATED transform path: projects with no granular data.

Routed from transform_rawdata.process_item() when the DSL `module` key is "PREAGGREGATED"
(the legacy DSL value "AGGREGATE" is canonicalised to this before dispatch - see
process_item()). These projects never produce eval parquet: for each source grain
declared in module_config.source_grains (fallback: the legacy key aggregation_levels,
same shape - a per-level {"file_pattern": ...} mapping, optional per-level
`"file_select": "latest"` to hand the module ONLY the lexicographically last matching
file (or `"file_select": "week_ending"` for ONLY the file whose name carries the reporting
week's own date, i.e. the date of the week folder) instead of the concatenation of all of them - for rolling-window exports that land
once per day where only the week-ending-dated one represents the reporting week, e.g.
Churchill Structured's annotation_*_rater_stats_last_7_days_<ISO date>.csv; any other
file_select value is a loud, item-failing ValueError), this module re-globs whatever
source files currently exist in the project's weekly raw folder and hands the
concatenation to the project's dedicated reshape module's

    generate_report(level, combined_df, weekdatestr, project_metadata) -> DataFrame

contract (unchanged). Every source_grains key MUST be one of cfg.ALL_QL_LEVELS (cfg.QL_LEVELS
plus the declare-only cfg.QL_SQL_ONLY_LEVELS, e.g. "stream") - an unknown key is a loud,
item-failing ValueError, never a silently-dropped level.

Cascade (build_ladder / _rollup)
---------------------------------
A reshape module is not required to produce every level - it typically ships one or two
grains (e.g. Teapot: a job-grain qa-report -> "contributor", an Overview tab ->
"objective") and the rest of the ladder is filled in by rolling up:

  - Walk cfg.QL_LEVELS finest to coarsest. A *declared* level always wins outright and
    is written as-is (data_origin="preaggregated") - even where a rollup could
    reproduce it, the module's own numbers are ground truth for its own grain.
  - A level coarser than at least one already-produced level ("last_available") but not
    itself declared is filled in. First offered to the reshape module under the
    CASCADE_LEVELS_HANDLED opt-in protocol (below); if the module doesn't claim the
    level (or claims it but declines this item), the generic `_rollup()` derives it
    from `last_available` (data_origin="preaggregated_rollup").
  - A level *finer* than every declared level can never be derived - rolling up loses
    information that can't be un-lost - and stays absent for the item. Logged once per
    item (not once per missing level).
  - A cfg.QL_SQL_ONLY_LEVELS member (e.g. "stream") sits outside the coarsening chain:
    if the module's own source_grains produces it, it is written as-is exactly like a
    standard declared level, and it is never used as a rollup source for the standard
    chain, because market<->rating_queue is many-to-many, not a coarsening (see
    level_stream.sql). When it is NOT declared, "stream" is filled in as the
    *degenerate* queue-less cut of the produced "objective" rows (one row per market,
    rating_queue_id/rating_queue_name NULL, every measure copied verbatim -
    `derive_stream_from_objective()`, data_origin="preaggregated_rollup"). This is
    exactly what level_stream.sql yields for an eval project whose transformer emits no
    rating queue at all (its GROUP BY collapses the NULL queue into one group per market),
    so every project - SQL or PREAGGREGATED - carries a ql-stream table with the same
    shape; a PREAGGREGATED source that DOES know its queues must declare "stream"
    itself to get the real per-queue split (2026-09, replacing the earlier
    "stays silently absent" rule).

Objective grain = MARKET (2026-11, Mercury deprecated)
------------------------------------------------------
Contributors resolve SRT id -> market on the Falcon roster
(pipeline_lib/lookups/market_resolution.py), never -> project objective. The "objective"
grain (and objective_label / stream / stream_label) is therefore keyed by `market`: one
row per market. project_objective_id/project_objective_name keep their columns but are
INFORMATIONAL only - at a market-keyed grain they carry the single PO of the group when
it is unambiguous, NA otherwise (_single_or_na); project_objective_target is the
market's target (market_resolution.lookup_market_targets, set by the reshape module at
its declared grain and carried up). objectives_distinct at workflow/project counts
distinct markets.

Label ladder (cfg.QL_LABEL_LEVELS - contributor_label / objective_label / workflow_label /
project_label, 2026-09): a second, independent coarsening chain with `label` in every
key, walked by build_ladder() with the same rules as the standard chain (declared wins,
CASCADE_LEVELS_HANDLED offer, generic _rollup() otherwise). Two rules fixed by design and
mirrored by level_*_label.sql: jobs_total/jobs_correct are always NULL in these tables
(LABEL_LADDER_NULL_COLUMNS - a job spans several labels), so the metric panel is
label-based for every base; and there is no target panel. A module whose source has no
label dimension declares no label grain and gets the degenerate label=NULL copy of each
standard level it produced (derive_label_level_from_twin(), cfg.QL_LABEL_TWIN); a module
that declares ANY label grain (e.g. the Churchill modules: contributor_label from the
daily per-question rates, project_label from the weekly totals) gets the real chain and
no degenerate rows. The two chains never feed each other: the standard levels are not
collapsed from the label ones (job counters can't be recovered) and vice versa.

CASCADE_LEVELS_HANDLED protocol: a reshape module MAY expose a module-level
``CASCADE_LEVELS_HANDLED`` set naming QL levels (beyond its own source_grains) it wants
to compute itself rather than let the generic rollup handle, by also implementing
generate_report() for those levels - called with `last_available` (the finest
already-produced ladder DataFrame) as the `combined_df` argument, NOT raw source data.
Absent attribute (the default) or a level outside the set means "use the generic
rollup" for that level. A module that does opt in may still decline case-by-case by
raising NotImplementedError or ValueError from generate_report; the engine catches that
and falls back to `_rollup()` rather than failing the item. Current opt-ins: the three
Churchill modules (mod_a01Hs00001q1a2{uIAA,VIAQ,WIAQ}-0_*) claim "objective"/"workflow"
and delegate straight to `rollup_with_job_fallback()` below - see that function's
docstring for why base-"multi" projects with job-grain-only sources need it.

`project_measures_verbatim` DSL key (2026-11; a module attribute until 2026-11-18): the
DSL MAY list, in ``module_config.project_measures_verbatim``, levels among objective/
workflow/objective_label/workflow_label. After the cascade, those levels keep the
rollup's identity, contributors_active and target panel, but their measures are replaced
by the declared project / project_label figures - for single-market sources whose
project-wide number is the client's own and the per-rater rollup can't reproduce it.
Validated by parse_project_measures_verbatim() (invalid -> ValueError, item fails), applied
by _overlay_project_measures(). Current users: the three Churchill projects.

`_rollup()` mirrors the shared shape of pipeline_lib/sql/levels/level_contributor.sql /
level_objective.sql / level_workflow.sql / level_project.sql in Python: additive
counters are summed (min_count=1, so an all-NULL group stays NULL rather than becoming
a misleading 0), identity-column distincts are recomputed exactly when the source grain
still carries the literal column (e.g. contributors_active = nunique(rater_id) rising
past contributor), other distinct counters are summed as a documented overestimate, and
the named metric panel (score/accuracy/precision/recall/f1/exact_agreement/
relative_agreement) is recomputed from the summed counters by `_recompute_metric_panel()`
- never averaged from the finer grain's per-row ratios, because ratios are not additive.
Read the four SQL templates above before touching either function; a cross-reference
comment belongs in them too (TODO, out of scope for this change - see report).

ql-project guard: before deriving/writing "project", the caller checks
ql_sync.sibling_project_ids(project_id) - if it returns more than [project_id], the
level is skipped with a warning (the SQL path, ql_sync.process_ql_item, recomputes this
level from every sibling segment on its own schedule; a PREAGGREGATED write here would
race it on the same shared file). Since that guard makes "project" single-segment
whenever it IS written here, build_ladder() also backfills
project_objective_target/raters_above_target/raters_evaluated/pct_raters_above_target
from the cascaded "workflow" row onto a *declared* "project" row when a reshape module
couldn't compute them itself (e.g. the Churchill modules' weekly project-grain source
has no per-objective/per-rater breakdown) - see the dedicated block in build_ladder().

Re-running with more source files present simply overwrites the output with an updated
aggregate; there is no notion of a partially-complete transform for this module. The
transformation_queue "aggregate" ql_sync marker (pre-set at transform time) is
unrelated bookkeeping and untouched here.
"""
import glob
import importlib
import logging
import os

import numpy as np
import pandas as pd

import pipeline_lib.config as cfg
import pipeline_lib.pipeline_utils as pu
import pipeline_lib.rater_exclusion as rater_exclusion
from pipeline_lib.lookups import market_resolution

RAWDATA_BASE_DIR = cfg.RAWDATA_ROOT_PATH

logger = logging.getLogger(__name__)


# Name of the opt-in module attribute described in the module docstring above.
CASCADE_LEVELS_HANDLED_ATTR = "CASCADE_LEVELS_HANDLED"

# DSL module_config.project_measures_verbatim (2026-11, see _overlay_project_measures): the
# levels whose measures are replaced by the declared project/project_label figures after
# the cascade. Was a module attribute (PROJECT_MEASURES_VERBATIM) until 2026-11-18 - moved
# to the DSL so the masterfile shows which levels come from the project-grain source; a
# module still exposing the attribute is ignored with a warning.
PROJECT_MEASURES_VERBATIM_KEY = "project_measures_verbatim"
PROJECT_MEASURES_VERBATIM_LEGACY_ATTR = "PROJECT_MEASURES_VERBATIM"
PROJECT_MEASURES_VERBATIM_LEVELS = ("objective", "workflow", "objective_label", "workflow_label")
VERBATIM_MEASURE_COLUMNS = (
    "jobs_distinct", "labels_total", "labels_correct", "tp", "fp", "tn", "fn",
    "labels_exact", "labels_relative", "weight_total", "weight_correct",
    "jobs_total", "jobs_correct",
    "score", "accuracy", "precision", "recall", "f1", "exact_agreement", "relative_agreement",
)

# Counters that are always safe to SUM across a rollup - the raw numerator/denominator
# pairs the metric panel is recomputed from (mirrors the fact_*.sql column set, present
# for every base - multi/ordm simply fill the base-specific ones with 0.0).
ADDITIVE_COUNTERS = (
    "labels_total", "labels_correct", "tp", "fp", "tn", "fn",
    "labels_exact", "labels_relative", "weight_total", "weight_correct",
    "jobs_total", "jobs_correct",
)

# Distinct counters that, at rollup time, can only be summed across groups (an
# overestimate: the same job/auditor/queue could in principle appear under more than
# one target-grain group). Kept apart from the *_active/*_distinct columns the engine
# recomputes exactly via nunique() on a literal id column still present at the source
# grain (contributors_active, objectives_distinct, segments_distinct - see _rollup).
SUMMABLE_DISTINCT_COUNTERS = (
    "jobs_distinct", "auditors_distinct", "audit_queues_distinct", "rating_queues_distinct",
)

# Rollup target level -> extra identity/group-by columns beyond the constant
# project+week identity every declared level already carries (mirrors the GROUP BY of
# the matching level_<level>.sql). Empty tuple = single row (no group-by key at all).
ROLLUP_IDENTITY_COLUMNS = {
    "contributor": ("rater_id",),
    # Objective grain = market (2026-11): project_objective_id is informational only.
    "objective": ("market",),
    "workflow": (),
    "project": (),
    # Label ladder (cfg.QL_LABEL_LEVELS): same keys as the twin plus `label`. A NULL
    # label (degenerate rows, or a source row with no label) is a group of its own -
    # groupby(dropna=False) below keeps it, mirroring DuckDB's GROUP BY on NULL.
    "contributor_label": ("rater_id", "label"),
    "objective_label": ("market", "label"),
    "workflow_label": ("label",),
    "project_label": ("label",),
}

# Label-ladder levels never carry job counters (a job spans several labels - summing a
# per-label jobs_total double counts), mirroring level_*_label.sql's NULL::DOUBLE.
LABEL_LADDER_NULL_COLUMNS = ("jobs_total", "jobs_correct")

# Extra attribute columns carried through a rollup (first non-null value in the group -
# the Python mirror of the SQL ANY_VALUE()/MAX() used for the same columns), keyed by
# target level. market_overridden is boolean and uses "any" instead (mirrors BOOL_OR).
# "contributor" carries project_objective_id/name/market too (level_contributor.sql picks
# them with MAX(), NOT as a group-by key - a rater resolves to one market in practice,
# but the SQL doesn't group on it, so neither does this). At the market-keyed "objective"
# grain the target is the market's own (uniform within the group); the informational
# project_objective_id/name are handled by ROLLUP_INFORMATIONAL_PO_LEVELS instead.
ROLLUP_CARRY_COLUMNS = {
    "contributor": ("project_objective_id", "project_objective_name", "market", "project_objective_target"),
    "objective": ("project_objective_target",),
    # label ladder: no target panel at all (targets are per-market, not per-label)
    "contributor_label": ("project_objective_id", "project_objective_name", "market"),
}

# Market-keyed grains whose project_objective_id/name are INFORMATIONAL (2026-11): the
# single PO of the group when unambiguous, NA otherwise - see _single_or_na().
ROLLUP_INFORMATIONAL_PO_LEVELS = ("objective", "objective_label")
ROLLUP_BOOL_OR_COLUMNS = {
    "contributor": ("market_overridden",),
    "objective": ("market_overridden",),
    "contributor_label": ("market_overridden",),
    "objective_label": ("market_overridden",),
}

# project_objective_target at "workflow"/"project" grain: a workflow (segment) or a
# whole project spans multiple markets with potentially different targets, so
# "first non-null" (_first_notna, used by ROLLUP_CARRY_COLUMNS above at the
# "objective" grain, where the group IS a single market) would be an arbitrary pick
# here. MAX() is the chosen rule instead (explicit user requirement) and must stay
# mirrored in level_workflow.sql / level_project.sql's own MAX(project_objective_target).
ROLLUP_MAX_COLUMNS = {
    "workflow": ("project_objective_target",),
    "project": ("project_objective_target",),
}

# Columns that exist in a level's schema but that the engine deliberately does NOT
# derive during a rollup (per design: is_above_target at the contributor grain is the
# reshape module's responsibility, never recomputed generically here - only
# raters_above_target/raters_evaluated/pct_raters_above_target at the objective grain
# roll it up). Still written as an explicit NA - never silently absent.
ROLLUP_EXPLICIT_NA_COLUMNS = {
    "contributor": ("is_above_target",),
}

# Identity columns constant within a single (project, week) item, carried through a
# rollup unconditionally when present. "project" is keyed by mercury_project_id alone
# (level_project.sql has no pipeline_project_id/segment column - it rolls up ACROSS
# segments) - every other level keeps the full per-segment identity.
ROLLUP_PASSTHROUGH_COLUMNS = {
    "contributor": ("mercury_project_id", "segment", "pipeline_project_id", "reporting_week"),
    "objective": ("mercury_project_id", "segment", "pipeline_project_id", "reporting_week"),
    "workflow": ("mercury_project_id", "segment", "pipeline_project_id", "reporting_week"),
    "project": ("mercury_project_id", "reporting_week"),
    "contributor_label": ("mercury_project_id", "segment", "pipeline_project_id", "reporting_week"),
    "objective_label": ("mercury_project_id", "segment", "pipeline_project_id", "reporting_week"),
    "workflow_label": ("mercury_project_id", "segment", "pipeline_project_id", "reporting_week"),
    "project_label": ("mercury_project_id", "reporting_week"),
}

# Canonical column order per rollup target level - copied from the final SELECT of the
# matching level_<level>.sql (minus project_name/segment_name, injected later by
# write_ql_table, and minus data_origin, appended there too). _rollup() builds columns
# by accumulation, so without this reindex the derived tables would carry the same
# column SET as the SQL path but in a different ORDER - same-level CSVs must look
# identical regardless of which path produced them.
LEVEL_COLUMN_ORDER = {
    "contributor": (
        "mercury_project_id", "segment", "pipeline_project_id", "reporting_week", "rater_id",
        "project_objective_id", "project_objective_name", "market", "market_overridden",
        "jobs_distinct", "auditors_distinct", "audit_queues_distinct", "rating_queues_distinct",
        "labels_total", "labels_correct", "tp", "fp", "tn", "fn", "labels_exact", "labels_relative",
        "weight_total", "weight_correct", "jobs_total", "jobs_correct",
        "score", "accuracy", "precision", "recall", "f1", "exact_agreement", "relative_agreement",
        "project_objective_target", "is_above_target",
        "pipeline_base", "pipeline_metric",
    ),
    "objective": (
        "mercury_project_id", "segment", "pipeline_project_id", "reporting_week",
        "project_objective_id", "project_objective_name", "market", "market_overridden",
        "contributors_active", "jobs_distinct", "auditors_distinct",
        "audit_queues_distinct", "rating_queues_distinct",
        "labels_total", "labels_correct", "tp", "fp", "tn", "fn", "labels_exact", "labels_relative",
        "weight_total", "weight_correct", "jobs_total", "jobs_correct",
        "score", "accuracy", "precision", "recall", "f1", "exact_agreement", "relative_agreement",
        "project_objective_target", "raters_above_target", "raters_evaluated",
        "pct_raters_above_target",
        "pipeline_base", "pipeline_metric",
    ),
    "workflow": (
        "mercury_project_id", "segment", "pipeline_project_id", "reporting_week",
        "contributors_active", "jobs_distinct", "auditors_distinct",
        "audit_queues_distinct", "rating_queues_distinct", "objectives_distinct",
        "labels_total", "labels_correct", "tp", "fp", "tn", "fn", "labels_exact", "labels_relative",
        "weight_total", "weight_correct", "jobs_total", "jobs_correct",
        "score", "accuracy", "precision", "recall", "f1", "exact_agreement", "relative_agreement",
        "project_objective_target", "raters_above_target", "raters_evaluated",
        "pct_raters_above_target",
        "pipeline_base", "pipeline_metric",
    ),
    "project": (
        "mercury_project_id", "reporting_week",
        "segments_distinct", "contributors_active", "jobs_distinct", "auditors_distinct",
        "audit_queues_distinct", "rating_queues_distinct", "objectives_distinct",
        "labels_total", "labels_correct", "tp", "fp", "tn", "fn", "labels_exact", "labels_relative",
        "weight_total", "weight_correct", "jobs_total", "jobs_correct",
        "score", "accuracy", "precision", "recall", "f1", "exact_agreement", "relative_agreement",
        "project_objective_target", "raters_above_target", "raters_evaluated",
        "pct_raters_above_target",
        "pipeline_base", "pipeline_metric",
    ),
    # Label ladder (level_<twin>_label.sql final SELECTs): the twin's columns with `label`
    # right after the twin's own key column(s) and WITHOUT the target panel
    # (project_objective_target / is_above_target / raters_*). jobs_total/jobs_correct
    # are kept as always-NULL columns (LABEL_LADDER_NULL_COLUMNS).
    "contributor_label": (
        "mercury_project_id", "segment", "pipeline_project_id", "reporting_week", "rater_id", "label",
        "project_objective_id", "project_objective_name", "market", "market_overridden",
        "jobs_distinct", "auditors_distinct", "audit_queues_distinct", "rating_queues_distinct",
        "labels_total", "labels_correct", "tp", "fp", "tn", "fn", "labels_exact", "labels_relative",
        "weight_total", "weight_correct", "jobs_total", "jobs_correct",
        "score", "accuracy", "precision", "recall", "f1", "exact_agreement", "relative_agreement",
        "pipeline_base", "pipeline_metric",
    ),
    "objective_label": (
        "mercury_project_id", "segment", "pipeline_project_id", "reporting_week",
        "project_objective_id", "label", "project_objective_name", "market", "market_overridden",
        "contributors_active", "jobs_distinct", "auditors_distinct",
        "audit_queues_distinct", "rating_queues_distinct",
        "labels_total", "labels_correct", "tp", "fp", "tn", "fn", "labels_exact", "labels_relative",
        "weight_total", "weight_correct", "jobs_total", "jobs_correct",
        "score", "accuracy", "precision", "recall", "f1", "exact_agreement", "relative_agreement",
        "pipeline_base", "pipeline_metric",
    ),
    "workflow_label": (
        "mercury_project_id", "segment", "pipeline_project_id", "reporting_week", "label",
        "contributors_active", "jobs_distinct", "auditors_distinct",
        "audit_queues_distinct", "rating_queues_distinct", "objectives_distinct",
        "labels_total", "labels_correct", "tp", "fp", "tn", "fn", "labels_exact", "labels_relative",
        "weight_total", "weight_correct", "jobs_total", "jobs_correct",
        "score", "accuracy", "precision", "recall", "f1", "exact_agreement", "relative_agreement",
        "pipeline_base", "pipeline_metric",
    ),
    "project_label": (
        "mercury_project_id", "reporting_week", "label",
        "segments_distinct", "contributors_active", "jobs_distinct", "auditors_distinct",
        "audit_queues_distinct", "rating_queues_distinct", "objectives_distinct",
        "labels_total", "labels_correct", "tp", "fp", "tn", "fn", "labels_exact", "labels_relative",
        "weight_total", "weight_correct", "jobs_total", "jobs_correct",
        "score", "accuracy", "precision", "recall", "f1", "exact_agreement", "relative_agreement",
        "pipeline_base", "pipeline_metric",
    ),
    # level_stream_label.sql final SELECT: stream's label twin - `label` after the PO column,
    # no target panel, jobs_* always NULL (LABEL_LADDER_NULL_COLUMNS).
    "stream_label": (
        "mercury_project_id", "segment", "pipeline_project_id", "reporting_week",
        "rating_queue_id", "rating_queue_name",
        "project_objective_id", "label", "project_objective_name", "market", "market_overridden",
        "contributors_active", "jobs_distinct", "auditors_distinct", "audit_queues_distinct",
        "labels_total", "labels_correct", "tp", "fp", "tn", "fn", "labels_exact", "labels_relative",
        "weight_total", "weight_correct", "jobs_total", "jobs_correct",
        "score", "accuracy", "precision", "recall", "f1", "exact_agreement", "relative_agreement",
        "pipeline_base", "pipeline_metric",
    ),
    # level_stream.sql final SELECT: the "objective" panel keyed additionally by rating
    # queue. Note it has NO rating_queues_distinct (the queue IS the key) and NO
    # objectives_distinct (market is a key too) - see derive_stream_from_objective().
    "stream": (
        "mercury_project_id", "segment", "pipeline_project_id", "reporting_week",
        "rating_queue_id", "rating_queue_name",
        "project_objective_id", "project_objective_name", "market", "market_overridden",
        "contributors_active", "jobs_distinct", "auditors_distinct", "audit_queues_distinct",
        "labels_total", "labels_correct", "tp", "fp", "tn", "fn", "labels_exact", "labels_relative",
        "weight_total", "weight_correct", "jobs_total", "jobs_correct",
        "score", "accuracy", "precision", "recall", "f1", "exact_agreement", "relative_agreement",
        "project_objective_target", "raters_above_target", "raters_evaluated",
        "pct_raters_above_target",
        "pipeline_base", "pipeline_metric",
    ),
}

# Metric-panel primary-metric aliases -> which recomputed column `score` should mirror.
# Domain matches pipeline_utils.get_project_metadata()'s known _project_metric values
# (docs: "QL score semantics"); accuracy/agreement/blank/unrecognised all fall through
# to `accuracy`.
_METRIC_ALIASES = {
    "f1": "f1",
    "precision": "precision",
    "recall": "recall",
    "exact": "exact_agreement",
    "exact agreement": "exact_agreement",
    "relative": "relative_agreement",
    "relative agreement": "relative_agreement",
}


class _ResolutionRecorder:
    """Records every market_resolution resolve() call a reshape module makes on the
    project's resolver while active, keyed (rater, queue_id, queue_name, signal) ->
    (market, rule) - the exact `resolved` shape market_resolution.resolution_detail()
    takes. market_resolution.get_resolver() returns one cached instance per project, so
    shadowing `resolve` on that instance observes the module's calls without the module
    doing anything differently. stop() always restores the class method."""

    def __init__(self, resolver):
        self.resolver = resolver
        self.resolved = {}

    def start(self):
        resolver, resolved = self.resolver, self.resolved
        original = type(resolver).resolve

        def recording_resolve(rater_id, queue_id=None, queue_name=None, signal=None, spec=None):
            result = original(resolver, rater_id, queue_id, queue_name, signal, spec)
            resolved[(rater_id, queue_id, queue_name, signal)] = result
            return result

        resolver.resolve = recording_resolve
        return self

    def stop(self):
        self.resolver.__dict__.pop("resolve", None)
        return self.resolved


def _source_market_detail(declared, resolver, resolved):
    """Traceability entries for raters whose market came straight from the source (e.g.
    Teapot: market from the workbook filename, no resolver call): one entry per distinct
    (rater, market) pair of the declared levels, for raters the resolver never saw. Same
    keys as market_resolution.resolution_detail(), rule "source_market"."""
    seen = {market_resolution.norm_id(key[0]) for key in resolved}
    pairs = set()
    for level_df in declared.values():
        if "rater_id" not in level_df.columns or "market" not in level_df.columns:
            continue
        for rater, market in zip(level_df["rater_id"], level_df["market"]):
            rater = market_resolution.norm_id(rater)
            if rater and rater not in seen:
                pairs.add((rater, None if pd.isna(market) else str(market)))
    out = []
    for rater, market in sorted(pairs, key=lambda p: (p[0], p[1] or "")):
        entry = resolver.rater_detail(rater)
        out.append({
            "rater_id": rater, "rating_queue_id": None, "rating_queue_name": None,
            "market_signal": market, "market": market, "rule": "source_market",
            "roster_markets": sorted(entry.markets) if entry else [],
        })
    return out


def _attach_resolution_detail(transform_info, resolver, resolved, declared=None):
    """Fold the market resolutions recorded during the item (_ResolutionRecorder) into
    transform_info's own "etl" sub-dict under "objective_resolution_detail" - the key
    transform_rawdata.generate_report() writes out as the *_po-resolution_<ts>.jsonl
    traceability file (historical name; since 2026-11 each entry is a rater -> MARKET
    resolution, market_resolution.resolution_detail() shape). Raters whose market came
    from the source itself (no resolver call) are added with rule "source_market" (see
    _source_market_detail). No-op when there is nothing to report."""
    detail = []
    if resolved:
        detail.extend(market_resolution.resolution_detail(resolver, resolved))
    if declared:
        detail.extend(_source_market_detail(declared, resolver, resolved or {}))
    if detail:
        transform_info.setdefault("etl", {})["objective_resolution_detail"] = detail


def _apply_exclusions_to_declared(declared, exclusions, project_id, data_week_str):
    """Drop the excluded raters (pipeline_lib/rater_exclusion.py) from every declared
    level that carries a literal rater_id - before build_ladder(), so the cascaded
    coarser levels are rolled up from the filtered rows. A declared level without
    rater_id (e.g. a weekly objective/project overview) can't be filtered: it is kept
    as-is, with a warning, since it still counts the excluded raters.

    Returns (declared, report) where report has the same shape as the granular path's
    transform_info["rater_exclusion"]."""
    warnings = list(exclusions.warnings)
    rows_excluded, raters_seen, filtered = 0, set(), {}
    unfiltered_levels = []
    for level, level_df in declared.items():
        if not exclusions.ids:
            filtered[level] = level_df
            continue
        if "rater_id" not in level_df.columns:
            unfiltered_levels.append(level)
            filtered[level] = level_df
            continue
        out, stats = rater_exclusion.apply_exclusions(level_df, exclusions)
        rows_excluded += stats["rows_excluded"]
        raters_seen |= exclusions.ids - set(stats["ids_not_found"])
        if out.empty:
            logger.info(f"Level '{level}' is empty once excluded raters are removed - project {project_id}, week {data_week_str}")
            continue
        filtered[level] = out

    if exclusions.ids and unfiltered_levels:
        warnings.append(
            f"declared level(s) {unfiltered_levels} carry no rater_id and still include the "
            f"excluded raters" + (" - every level is affected" if len(unfiltered_levels) == len(declared) else "")
        )
    for warning in warnings[len(exclusions.warnings):]:
        logger.warning(f"Project {project_id} - week {data_week_str}: rater exclusion: {warning}")

    not_found = sorted(exclusions.ids - raters_seen)
    report = exclusions.report() | {
        "warnings": warnings,
        "rows_excluded": rows_excluded,
        "raters_excluded": len(raters_seen),
        "ids_excluded": sorted(raters_seen)[:rater_exclusion.IDS_SHOWN],
        "ids_not_found_count": len(not_found),
        "ids_not_found": not_found[:rater_exclusion.IDS_SHOWN],
    }
    return filtered, report


def process_preaggregated_item(item, project_metadata):
    """Handles a transformation_queue item for a project whose DSL module is
    "PREAGGREGATED" (canonicalised from the legacy "AGGREGATE" value upstream).

    See the module docstring for the full source_grains / cascade / rollup contract.
    Builds the ladder with compute_preaggregated_ladder() (no writes), then writes every
    produced level through ql_sync.write_ql_table.
    """
    project_id = item["project_id"]
    ok, process_item_dict, ladder, origins = compute_preaggregated_ladder(item, project_metadata)
    if not ok:
        return False, process_item_dict
    data_week_str = process_item_dict["content_weeks"][0]

    # Lazy import: keeps ql_sync (and its own imports) out of the PREAGGREGATED import
    # path until a project actually produces a real QL-ladder table.
    from pipeline_lib.ql_sync import write_ql_table, sibling_project_ids, mercury_id_of, ql_table_basename

    output_filenames = []
    for level, level_df in ladder.items():
        if level in cfg.QL_PROJECT_GRAIN_LEVELS:
            siblings = [s for s in sibling_project_ids(project_id) if s != project_id]
            if siblings:
                logger.warning(
                    "Skipping ql-%s for %s: sibling segment(s) %s present - the SQL "
                    "path (ql_sync.process_ql_item) recomputes this level from every "
                    "segment on its own schedule; writing it here would race that shared "
                    "file.", level, project_id, siblings,
                )
                continue
            owner_id = mercury_id_of(project_id)
        else:
            owner_id = project_id

        write_ql_table(level_df, owner_id, data_week_str, level, data_origin=origins[level])
        output_filenames.append(ql_table_basename(owner_id, data_week_str, level))

    process_item_dict["output_filenames"] = output_filenames
    return True, process_item_dict


def compute_preaggregated_ladder(item, project_metadata):
    """Everything process_preaggregated_item() does EXCEPT writing: re-glob the declared
    source grains, run the reshape module, apply the rater exclusion file, cascade the
    ladder (build_ladder) and record the market resolutions. No file is written - usable
    in memory (verification, dry runs).

    Returns (ok, process_item_dict, ladder, origins); ladder/origins are None when ok is
    False. On success process_item_dict carries transform_info and content_weeks (the
    caller adds output_filenames)."""
    project_id = item["project_id"]
    data_week = pd.to_datetime(item["data_week"], errors="coerce")
    data_week_str = data_week.strftime("%Y-%m-%d")

    process_item_dict = {}

    project_config = project_metadata.get("project_config", {}) or {}
    module_config = project_config.get("module_config", {}) or {}

    source_grains = module_config.get("source_grains")
    if not source_grains:
        source_grains = module_config.get("aggregation_levels", {})
        if source_grains:
            logger.info(
                "Project %s: DSL config uses the legacy 'aggregation_levels' key - "
                "rename to 'source_grains' when convenient (same shape, kept as a "
                "back-compat fallback)", project_id,
            )
    sheet_name = module_config.get("sheet_name")

    if not source_grains:
        logger.error(f"No source_grains declared for PREAGGREGATED project {project_id}")
        process_item_dict["transform_info"] = {"transform_error": "source_grains_missing_in_declaration"}
        return False, process_item_dict, None, None

    unknown_levels = [level for level in source_grains if level not in cfg.ALL_QL_LEVELS]
    if unknown_levels:
        # Loud and item-failing by design: a typo'd level key used to degrade into a
        # silent legacy CSV output. There is no legacy path left to fall back to.
        # cfg.ALL_QL_LEVELS (not just cfg.QL_LEVELS) is the valid domain: a module MAY
        # declare a QL_SQL_ONLY_LEVELS member (e.g. "stream") directly if its raw source
        # happens to carry that grain - see build_ladder()'s docstring.
        raise ValueError(
            f"Project {project_id}: source_grains declares unknown QL level(s) "
            f"{unknown_levels} (expected among {cfg.ALL_QL_LEVELS})"
        )

    # Validated before any file is read (same contract as unknown_levels above);
    # build_ladder() re-reads it, it's a pure parse.
    parse_project_measures_verbatim(module_config, project_id)

    project_base = project_metadata.get("project_base", None)
    if not project_base:
        logger.error(f"Project base not defined for project {project_id}")
        process_item_dict["transform_info"] = {"transform_error": "project_base_not_defined"}
        return False, process_item_dict, None, None

    week_folder_info = pu.get_week_folder(data_week, project_id, RAWDATA_BASE_DIR)
    week_folder = week_folder_info["path"]
    if not week_folder or not os.path.isdir(week_folder):
        logger.error(f"Week folder not found for project {project_id} - week {data_week_str}")
        process_item_dict["transform_info"] = {"transform_error": "week_folder_not_found"}
        return False, process_item_dict, None, None

    try:
        # All per-project modules live in project_transformers (one folder, two
        # contracts): PREAGGREGATED reshape modules expose generate_report(), granular
        # ADHOC modules expose transform().
        module_name = pu.resolve_project_module("pipeline_lib.project_transformers", project_id)
        report_module = importlib.import_module(module_name)
    except ImportError as e:
        logger.error(f"Failed to load preaggregated transformer for project '{project_id}': {e}")
        process_item_dict["transform_info"] = {"transform_error": f"preaggregated_module_not_found: {e}"}
        return False, process_item_dict, None, None

    # Weekly rater exclusion file (FOB-551): loaded before the module runs so a broken
    # file fails the item before anything is written.
    try:
        exclusions = rater_exclusion.load_week_exclusions(week_folder, project_config)
    except rater_exclusion.ExclusionFileError as e:
        logger.error(f"Invalid rater exclusion file for project {project_id} - week {data_week_str}: {e.message}")
        process_item_dict["transform_info"] = {"transform_error": e.code, "rater_exclusion": {"error": e.message}}
        return False, process_item_dict, None, None

    # Market-resolution recording starts before the module runs at all and is harvested
    # once, after the whole ladder (declared + cascaded levels) is built - same per-item
    # scope as the granular path's `resolved` dict. market_resolution.get_resolver()
    # returns the identical cached instance the reshape module's own get_resolver()
    # call gets, so _ResolutionRecorder observes its resolve() calls transparently.
    # Modules whose market comes from the source itself (Teapot) never call the
    # resolver: their raters are reported with rule "source_market" instead - see
    # _attach_resolution_detail.
    resolver = market_resolution.get_resolver(project_id)
    recorder = _ResolutionRecorder(resolver).start()

    combined_by_pattern = {}

    def get_combined_df(file_pattern, file_select=None):
        cache_key = (file_pattern, file_select)
        if cache_key not in combined_by_pattern:
            matches = sorted(
                m for m in glob.glob(os.path.join(week_folder, file_pattern))
                if not rater_exclusion.is_exclusion_file(m)
            )
            if file_select == "latest" and matches:
                # Dates in these filenames are ISO (YYYY-MM-DD), so the lexicographic
                # sort above is chronological: keep only the newest file of the family
                # for the week (e.g. the Friday-dated rolling last-7-days export).
                matches = matches[-1:]
            elif file_select == "week_ending":
                # Only the file dated as the reporting week itself (= the week folder's
                # date, ISO in the filename), never a later/earlier one that landed in
                # the same folder. No such file -> empty, reported as no_source_rows.
                matches = [m for m in matches if data_week_str in os.path.basename(m)]
            daily_dfs = []
            files_read = []
            for match in matches:
                try:
                    daily_dfs.append(pu.load_df_from_filepath(match, sheet_name=sheet_name))
                    files_read.append(os.path.basename(match))
                except Exception as e:
                    logger.warning(f"Could not load preaggregated source file {match}: {e}")
            # files_read is what the item ACTUALLY consumed - the report shows it because
            # the queue item's own (triggering) file is irrelevant here: every item of a
            # project-week re-globs the folder, and with file_select="latest" the trigger
            # is usually not even among the files read.
            combined_by_pattern[cache_key] = (
                pd.concat(daily_dfs, ignore_index=True) if daily_dfs else pd.DataFrame(),
                files_read,
            )
        return combined_by_pattern[cache_key]

    declared = {}
    # Kept in transform_info on every no-output/failure path so the sidecar report
    # explains whether a configured grain found no rows, produced an empty table, or
    # failed inside the project transformer.  Previously these details lived only in
    # pipeline.log and a PREAGGREGATED item with zero outputs was reported as SUCCESS.
    grain_stats = {}
    try:
        for level, level_config in source_grains.items():
            file_pattern = level_config.get("file_pattern")
            if not file_pattern:
                logger.error(f"Missing file_pattern for level '{level}' in project {project_id}")
                grain_stats[level] = {
                    "file_pattern": None,
                    "rows_read": 0,
                    "result": "missing_file_pattern",
                }
                continue

            file_select = level_config.get("file_select")
            if file_select not in (None, "latest", "week_ending"):
                # Same loudness contract as an unknown source_grains level: a typo here
                # silently concatenating 7 rolling-window files would corrupt the level.
                raise ValueError(
                    f"Unknown file_select '{file_select}' for level '{level}' in project "
                    f"{project_id} - supported values are 'latest' and 'week_ending'"
                )

            combined_df, files_read = get_combined_df(file_pattern, file_select)
            grain_stats[level] = {
                "file_pattern": file_pattern,
                "file_select": file_select,
                "files_read": files_read,
                "rows_read": int(len(combined_df)),
            }
            if combined_df.empty:
                grain_stats[level]["result"] = "no_source_rows"
                logger.info(
                    f"No source files yet for level '{level}' (pattern {file_pattern}) - "
                    f"project {project_id}, week {data_week_str}"
                )
                continue

            report_df = report_module.generate_report(level, combined_df, data_week_str, project_metadata)
            if report_df is None or report_df.empty:
                grain_stats[level]["result"] = "empty_report"
                grain_stats[level]["rows_out"] = 0
                logger.info(
                    f"Empty level '{level}' produced for project {project_id}, "
                    f"week {data_week_str} - skipping"
                )
                continue
            grain_stats[level]["result"] = "produced"
            grain_stats[level]["rows_out"] = int(len(report_df))
            declared[level] = report_df
    except Exception as e:
        if "level" in locals() and level in grain_stats:
            grain_stats[level]["result"] = "transformer_error"
            grain_stats[level]["error"] = str(e)
        recorder.stop()
        logger.error(f"Error generating preaggregated reports for project {project_id}: {e}")
        process_item_dict["transform_info"] = {
            "transform_error": f"{e}",
            "etl": {"preaggregated_grains": grain_stats},
        }
        return False, process_item_dict, None, None

    # Always recorded, so the report states whether an exclusion file was provided.
    declared, exclusion_report = _apply_exclusions_to_declared(declared, exclusions, project_id, data_week_str)

    if not declared:
        resolved = recorder.stop()
        logger.error(f"No preaggregated reports produced for project {project_id} - week {data_week_str}")
        process_item_dict["transform_info"] = {
            "transform_error": "no_preaggregated_output",
            "project_id": project_id,
            "project_name": project_metadata.get("project_name"),
            "etl": {"preaggregated_grains": grain_stats},
        }
        _attach_resolution_detail(process_item_dict["transform_info"], resolver, resolved)
        if exclusion_report:
            process_item_dict["transform_info"]["rater_exclusion"] = exclusion_report
        process_item_dict["content_weeks"] = [data_week_str]
        process_item_dict["output_filenames"] = []
        return False, process_item_dict, None, None

    try:
        ladder, origins = build_ladder(declared, project_id, data_week_str, project_metadata, report_module)
    except Exception as e:
        recorder.stop()
        logger.error(f"Error building QL ladder for project {project_id}: {e}")
        process_item_dict["transform_info"] = {"transform_error": f"ladder_build_failed: {e}"}
        return False, process_item_dict, None, None

    # Harvested once the whole ladder is built (declared + cascaded levels) - see the
    # recorder start above.
    resolved = recorder.stop()

    process_item_dict["transform_info"] = {
        "project_id": project_id,
        "project_name": project_metadata.get("project_name"),
        # Also on success (it used to be attached on the failure paths only), so the
        # report always names the source files each grain actually read.
        "etl": {"preaggregated_grains": grain_stats},
    }
    _attach_resolution_detail(process_item_dict["transform_info"], resolver, resolved, declared)
    if exclusion_report:
        process_item_dict["transform_info"]["rater_exclusion"] = exclusion_report
    process_item_dict["content_weeks"] = [data_week_str]

    return True, process_item_dict, ladder, origins


def parse_project_measures_verbatim(module_config, project_id):
    """frozenset of levels from DSL module_config.project_measures_verbatim (empty when
    absent). Loud by design, like an unknown source_grains level: anything but a list of
    levels among PROJECT_MEASURES_VERBATIM_LEVELS, or a level whose source grain
    (project / project_label) is not declared in source_grains, raises ValueError."""
    raw = (module_config or {}).get(PROJECT_MEASURES_VERBATIM_KEY)
    if raw is None:
        return frozenset()
    if not isinstance(raw, list) or not all(isinstance(x, str) for x in raw):
        raise ValueError(
            f"Project {project_id}: module_config.{PROJECT_MEASURES_VERBATIM_KEY} must be a "
            f"list of level names, got {raw!r}")
    unknown = [x for x in raw if x not in PROJECT_MEASURES_VERBATIM_LEVELS]
    if unknown:
        raise ValueError(
            f"Project {project_id}: module_config.{PROJECT_MEASURES_VERBATIM_KEY} has invalid "
            f"level(s) {unknown} (expected among {list(PROJECT_MEASURES_VERBATIM_LEVELS)})")
    grains = module_config.get("source_grains") or module_config.get("aggregation_levels") or {}
    missing = sorted({"project_label" if x in cfg.QL_LABEL_LEVELS else "project" for x in raw}
                     - set(grains))
    if missing:
        raise ValueError(
            f"Project {project_id}: module_config.{PROJECT_MEASURES_VERBATIM_KEY} needs "
            f"source_grains {missing} declared (the figures it copies)")
    return frozenset(raw)


def build_ladder(declared, project_id, data_week_str, project_metadata, report_module):
    """Cascade `declared` (the reshape module's own output, keyed by QL level) up the
    full ladder. See the module docstring for the full algorithm. Pure function - no
    I/O - so it's testable in isolation.

    Returns (ladder, origins):
      ladder  = {level: DataFrame} for every level actually produced (declared + derived)
      origins = {level: "preaggregated" | "preaggregated_rollup"}

    Also backfills project_objective_target/raters_above_target/raters_evaluated/
    pct_raters_above_target onto a *declared* "project" level from the cascaded
    "workflow" level when the module couldn't compute them itself (see the dedicated
    block below the main loop for why - single-segment equivalence).
    """
    ladder = {}
    origins = {}
    last_available_level = None
    last_available_df = None
    below_grain = []

    handled_levels = getattr(report_module, CASCADE_LEVELS_HANDLED_ATTR, frozenset())

    # --- standard chain (+ the declare-only SQL-only levels); the label ladder is a
    #     separate chain walked below ---
    for level in cfg.QL_LEVELS + cfg.QL_SQL_ONLY_LEVELS:
        if level in declared:
            ladder[level] = declared[level]
            origins[level] = "preaggregated"
            # Only the standard chain (cfg.QL_LEVELS) feeds the rollup cursor - a
            # declare-only level (e.g. "stream", cfg.QL_SQL_ONLY_LEVELS) sits outside the
            # finest-to-coarsest chain (market<->rating_queue is many-to-many, not a
            # coarsening - see level_stream.sql), so it must never become the base a
            # standard level rolls up from, even when a module happens to provide it.
            if level in cfg.QL_LEVELS:
                last_available_level = level
                last_available_df = declared[level]
            continue

        if level not in cfg.QL_LEVELS:
            # QL_SQL_ONLY_LEVELS member not provided by this module: never derived by
            # the generic _rollup() (same many-to-many reason as above) and never a
            # below_grain warning. "stream" specifically is filled in AFTER the loop as
            # the degenerate queue-less cut of "objective" - see below.
            continue

        if last_available_df is None:
            # Finer than every declared grain - rolling up cannot manufacture rows that
            # were never produced. Collected and warned about once, below.
            below_grain.append(level)
            continue

        derived_df = None
        if level in handled_levels:
            try:
                derived_df = report_module.generate_report(
                    level, last_available_df, data_week_str, project_metadata
                )
            except (NotImplementedError, ValueError) as e:
                logger.info(
                    "Project %s: module declined cascade level '%s' (%s) - falling back "
                    "to the generic rollup", project_id, level, e,
                )
                derived_df = None

        if derived_df is None or (hasattr(derived_df, "empty") and derived_df.empty):
            derived_df = _rollup(last_available_df, last_available_level, level, project_metadata)

        ladder[level] = derived_df
        origins[level] = "preaggregated_rollup"
        last_available_level = level
        last_available_df = derived_df

    if below_grain:
        logger.warning(
            "Project %s week %s: QL level(s) %s are finer than every declared "
            "source_grain and cannot be derived by rolling up - staying absent for "
            "this item", project_id, data_week_str, below_grain,
        )

    # --- label ladder (cfg.QL_LABEL_LEVELS, 2026-09): its own finest-to-coarsest chain,
    #     cascaded exactly like the standard one (declared wins, CASCADE_LEVELS_HANDLED
    #     offer, generic _rollup() - label -> objective -> workflow -> project IS a real
    #     coarsening). A module that declares NO label grain at all gets the degenerate
    #     label=NULL copy of each standard level it produced (derive_label_level_from_twin),
    #     so every project carries the same table set. A module that declares at least one
    #     label grain gets NO degenerate rows: finer undeclared label levels stay absent
    #     (below grain), coarser ones roll up from the real label data - mixing real
    #     labels at one grain with a NULL label at a finer one would be incoherent. ---
    label_declared = [lv for lv in cfg.QL_LABEL_LEVELS if lv in declared]
    if label_declared:
        label_cursor_level = None
        label_cursor_df = None
        label_below_grain = []
        for level in cfg.QL_LABEL_LEVELS:
            if level in declared:
                ladder[level] = declared[level]
                origins[level] = "preaggregated"
                label_cursor_level, label_cursor_df = level, declared[level]
                continue
            if label_cursor_df is None:
                label_below_grain.append(level)
                continue
            derived_df = None
            if level in handled_levels:
                try:
                    derived_df = report_module.generate_report(
                        level, label_cursor_df, data_week_str, project_metadata
                    )
                except (NotImplementedError, ValueError) as e:
                    logger.info(
                        "Project %s: module declined cascade level '%s' (%s) - falling back "
                        "to the generic rollup", project_id, level, e,
                    )
                    derived_df = None
            if derived_df is None or (hasattr(derived_df, "empty") and derived_df.empty):
                derived_df = _rollup(label_cursor_df, label_cursor_level, level, project_metadata)
            ladder[level] = derived_df
            origins[level] = "preaggregated_rollup"
            label_cursor_level, label_cursor_df = level, derived_df
        if label_below_grain:
            logger.warning(
                "Project %s week %s: label-ladder level(s) %s are finer than every declared "
                "label source_grain and cannot be derived by rolling up - staying absent for "
                "this item", project_id, data_week_str, label_below_grain,
            )
    else:
        for level in cfg.QL_LABEL_LEVELS:
            twin = cfg.QL_LABEL_TWIN[level]
            if twin in ladder:
                ladder[level] = derive_label_level_from_twin(ladder[twin], level)
                origins[level] = "preaggregated_rollup"
        made = [lv for lv in cfg.QL_LABEL_LEVELS if lv in ladder]
        if made:
            logger.info(
                "Project %s week %s: no label source_grain declared - label ladder %s written "
                "as the degenerate label=NULL cut of the standard levels",
                project_id, data_week_str, made,
            )

    # Opt-in "project measures verbatim" overlay (2026-11) - BEFORE the stream
    # derivation below, so ql-stream/ql-stream-label (verbatim copies of objective/
    # objective_label) inherit it. See _overlay_project_measures().
    module_config = (project_metadata.get("project_config") or {}).get("module_config") or {}
    verbatim_levels = parse_project_measures_verbatim(module_config, project_id)
    if getattr(report_module, PROJECT_MEASURES_VERBATIM_LEGACY_ATTR, None):
        logger.warning(
            "Project %s: module attribute %s is ignored since 2026-11-18 - declare "
            "module_config.%s in the DSL instead", project_id,
            PROJECT_MEASURES_VERBATIM_LEGACY_ATTR, PROJECT_MEASURES_VERBATIM_KEY)
    if verbatim_levels:
        _overlay_project_measures(ladder, origins, declared, verbatim_levels, project_id, data_week_str)

    # Degenerate "stream" (2026-09): every project carries a ql-stream table. A module
    # that knows its rating queues declares "stream" itself (handled in the loop above);
    # otherwise the table is the queue-less cut of the produced "objective" rows - one
    # row per market with rating_queue_id/rating_queue_name NULL and every measure copied
    # verbatim. This is NOT a rollup (nothing is summed or recomputed): it is the exact
    # output level_stream.sql produces for an eval project whose transformer emits no
    # rating queue (its GROUP BY collapses the NULL queue into a single group per market),
    # reproduced here so the SQL and PREAGGREGATED paths give consumers the same table
    # set. It needs "objective" - declared or rolled up - to exist for this item.
    if "stream" not in ladder and "objective" in ladder:
        ladder["stream"] = derive_stream_from_objective(ladder["objective"])
        origins["stream"] = "preaggregated_rollup"
        logger.info(
            "Project %s week %s: 'stream' not declared - written as the queue-less "
            "(rating_queue_name NULL) cut of 'objective' (%d row(s))",
            project_id, data_week_str, len(ladder["stream"]),
        )

    # Degenerate "stream_label" (2026-09): stream's label twin, same declare-only status.
    # From the real "objective_label" rows with the queue NULL when the module has labels,
    # else from "stream" with the label NULL - see derive_stream_label().
    if "stream_label" not in ladder:
        stream_label = derive_stream_label(ladder)
        if stream_label is not None:
            ladder["stream_label"] = stream_label
            origins["stream_label"] = "preaggregated_rollup"
            logger.info(
                "Project %s week %s: 'stream_label' not declared - written as the degenerate "
                "cut of %s (%d row(s))", project_id, data_week_str,
                "'objective_label' (queue NULL)" if label_declared else "'stream' (label NULL)",
                len(stream_label),
            )

    # Declared-"project"-grain backfill: a reshape module that declares "project" as its
    # own source grain (e.g. the three Churchill modules, whose weekly overall-stats file
    # is a single project-wide total with no per-objective/per-rater breakdown at all)
    # cannot compute project_objective_target/raters_above_target/raters_evaluated/
    # pct_raters_above_target from that source - those land as explicit NA in the
    # module's own PROJECT_COLUMNS output (see e.g. _generate_project() in the Churchill
    # modules). "project" is only ever written here for a single-segment project (the
    # sibling guard in process_preaggregated_item skips ql-project otherwise), which
    # means the cascaded "workflow" row (the segment) and "project" row (the whole
    # project) describe the exact same population for these 4 columns - so backfill from
    # workflow instead of duplicating this logic in every reshape module. Never
    # overwrites a value the module actually declared (only fills where absent/NA).
    backfill_cols = (
        "project_objective_target", "raters_above_target", "raters_evaluated",
        "pct_raters_above_target",
    )
    if "project" in declared and "workflow" in ladder:
        workflow_df = ladder["workflow"]
        project_df = ladder["project"]
        if len(workflow_df) == 1 and len(project_df) >= 1:
            workflow_row = workflow_df.iloc[0]
            for col in backfill_cols:
                if col not in project_df.columns:
                    project_df[col] = pd.NA
                if col in workflow_df.columns:
                    missing = project_df[col].isna()
                    if missing.any():
                        project_df.loc[missing, col] = workflow_row[col]
            ladder["project"] = project_df

    return ladder, origins


def _overlay_project_measures(ladder, origins, declared, levels, project_id, data_week_str):
    """DSL module_config.project_measures_verbatim (2026-11): copy the measures (counters + metric
    panel, VERBATIM_MEASURE_COLUMNS) of the module's DECLARED "project" / "project_label"
    row(s) onto the already-built objective / workflow (label twins: per label) rows.

    For single-market PREAGGREGATED sources whose project-wide figure is the client's
    own number (the Churchill files) while objective/workflow are rolled up from the
    per-rater rows - which never reproduces it exactly (reconstructed per-rater
    counters, double-review instances, rounding). Everything else on the row is kept
    from the rollup: identity, contributors_active, the target panel (objective target,
    raters_above_target/raters_evaluated/pct from the per-rater is_above_target), so
    the declared-project backfill of the target panel from workflow keeps working.

    Applied only where the copy is the same population as the project row: never when
    the project has sibling segments (the project row would span all of them); an
    objective grain only when it has exactly one market (otherwise that level keeps
    its rollup, logged). Mutates ladder/origins in place; overlaid levels get
    data_origin "preaggregated" (their measures are source figures, not a rollup)."""
    from pipeline_lib.ql_sync import sibling_project_ids  # lazy: keep ql_sync off the import path
    if len(sibling_project_ids(project_id)) > 1:
        logger.warning(
            "Project %s week %s: %s set but the project has sibling segments - the "
            "project row spans all of them, overlay skipped", project_id, data_week_str,
            PROJECT_MEASURES_VERBATIM_KEY,
        )
        return

    for level in levels:
        if level not in ladder:
            continue
        is_label = level in cfg.QL_LABEL_LEVELS
        source = declared.get("project_label" if is_label else "project")
        if source is None or source.empty:
            logger.warning("Project %s week %s: no declared %s row - '%s' keeps its rollup",
                           project_id, data_week_str, "project_label" if is_label else "project", level)
            continue
        target = ladder[level].copy()
        if level.startswith("objective"):
            # Objective grain = market (2026-11): one market <=> the project population.
            markets = target["market"].unique()
            if len(markets) != 1:
                logger.warning(
                    "Project %s week %s: '%s' spans %d markets %s - the project figures "
                    "can't be attributed to one, keeping the rollup", project_id,
                    data_week_str, level, len(markets), list(markets),
                )
                continue
        columns = [c for c in VERBATIM_MEASURE_COLUMNS if c in target.columns and c in source.columns]
        if is_label:
            # jobs_* stay NULL on the label ladder whatever the source carries.
            columns = [c for c in columns if c not in LABEL_LADDER_NULL_COLUMNS]
            by_label = source.drop_duplicates("label", keep="last").set_index("label")
            missing = sorted(set(target["label"].dropna()) - set(by_label.index))
            if missing:
                logger.warning("Project %s week %s: label(s) %s absent from project_label - "
                               "'%s' keeps the rollup for them", project_id, data_week_str, missing, level)
            hit = target["label"].isin(by_label.index)
            for col in columns:
                mapped = pd.to_numeric(target["label"].map(by_label[col]), errors="coerce")
                target[col] = mapped.where(hit, pd.to_numeric(target[col], errors="coerce"))
        else:
            if len(target) != 1:
                continue
            row = source.iloc[-1]
            for col in columns:
                target[col] = pd.to_numeric(pd.Series([row[col]] * len(target), index=target.index),
                                            errors="coerce")
        ladder[level] = target
        origins[level] = "preaggregated"
        logger.info("Project %s week %s: '%s' measures taken verbatim from the declared project grain",
                    project_id, data_week_str, level)


def _first_notna(series):
    notna = series.dropna()
    return notna.iloc[0] if len(notna) else pd.NA


def _single_or_na(series):
    """The single distinct non-null value of `series`, NA when there is none or several -
    the rule for INFORMATIONAL columns at a market-keyed grain (2026-11)."""
    values = series.dropna().unique()
    return values[0] if len(values) == 1 else pd.NA


def _single_po(group):
    """(project_objective_id, project_objective_name) of a market-keyed group: the single
    PO when unambiguous (its name: the single name seen for that id, else NA), else
    (NA, NA). Informational only - never a key."""
    po_id = _single_or_na(group["project_objective_id"])
    if pd.isna(po_id) or "project_objective_name" not in group.columns:
        return po_id, pd.NA
    return po_id, _single_or_na(group.loc[group["project_objective_id"] == po_id, "project_objective_name"])


def derive_label_level_from_twin(twin_df, level):
    """The degenerate label-ladder table for a PREAGGREGATED project whose source has no
    label dimension: one row per row of the standard twin level (cfg.QL_LABEL_TWIN), with
    `label` NULL, jobs_total/jobs_correct nulled (label-ladder rule), the target panel
    dropped and every other column - the metric panel included - copied VERBATIM. The
    panel is deliberately not recomputed: with a single NULL label per group the label
    row IS the twin row, and recomputing it under the label-only rule would turn a
    job-grain-only source's (Teapot, Stonecoal) score into NULL for no gain. Projected
    onto LEVEL_COLUMN_ORDER[level]; columns write_ql_table injects are stripped, since
    the caller re-injects them. Pure function; also used by utils/ql_backfill_label_ladder.py."""
    if level not in cfg.QL_LABEL_TWIN:
        raise ValueError(f"derive_label_level_from_twin: '{level}' is not a label-ladder level")
    out = twin_df.copy()
    out = out.drop(columns=[c for c in ("project_name", "segment_name", "data_origin") if c in out.columns])
    out["label"] = pd.NA
    for col in LABEL_LADDER_NULL_COLUMNS:
        out[col] = np.nan
    return out.reindex(columns=list(LEVEL_COLUMN_ORDER[level])).reset_index(drop=True)


def derive_stream_from_objective(objective_df, level="stream"):
    """The degenerate, queue-less ql-stream table for an "objective" table whose source
    has no rating-queue signal: one row per objective (= market) row, `rating_queue_id` /
    `rating_queue_name` NULL, every other column copied as-is, projected onto
    level_stream.sql's exact column set and order (drops "objective"-only columns such
    as `rating_queues_distinct`; any stream column the objective frame lacks lands as an
    explicit NA). No measure is recomputed - with a single NULL queue per market the
    (queue, market) group IS the market group, so this equals what level_stream.sql returns for an eval
    project with no queue data. `level="stream_label"` does the same from an
    "objective_label" table (label kept in the key) onto level_stream_label.sql's columns.
    Pure function; also used by utils/ql_backfill_stream.py / ql_backfill_label_ladder.py
    to fill historical weeks from already-written parquet. Columns write_ql_table injects
    (project_name, segment_name, data_origin) are stripped if present, since the caller
    re-injects them."""
    if level not in ("stream", "stream_label"):
        raise ValueError(f"derive_stream_from_objective: unsupported level '{level}'")
    out = objective_df.copy()
    out = out.drop(columns=[c for c in ("project_name", "segment_name", "data_origin") if c in out.columns])
    out["rating_queue_id"] = pd.NA
    out["rating_queue_name"] = pd.NA
    return out.reindex(columns=list(LEVEL_COLUMN_ORDER[level])).reset_index(drop=True)


def derive_stream_label(ladder):
    """The degenerate ql-stream-label for a ladder that didn't declare "stream_label":
    from "objective_label" with the queue NULL when the module produced real label rows
    (mirrors level_stream_label.sql on a queue-less fact), else from "stream" with the
    label NULL (the module has no label dimension at all). Returns None when neither
    source is in `ladder`. Pure function; shared with utils/ql_backfill_label_ladder.py."""
    objective_label = ladder.get("objective_label")
    if objective_label is not None and len(objective_label) and objective_label["label"].notna().any():
        return derive_stream_from_objective(objective_label, level="stream_label")
    stream = ladder.get("stream")
    if stream is not None:
        return derive_label_level_from_twin(stream, "stream_label")
    return None


def _safe_ratio(num, den):
    """num/den elementwise, NaN (never a divide error, never a misleading 0) wherever
    den is 0 or NaN - the Python mirror of every `CASE WHEN x = 0 THEN NULL ELSE ...`
    guard in the level_*.sql metric panels."""
    num = pd.to_numeric(num, errors="coerce").astype("float64")
    den = pd.to_numeric(den, errors="coerce").astype("float64")
    with np.errstate(divide="ignore", invalid="ignore"):
        ratio = num / den
    return ratio.where(den.notna() & (den != 0), other=np.nan)


def _recompute_metric_panel(out, base, metric):
    """Recompute the named metric panel (score/accuracy/precision/recall/f1/
    exact_agreement/relative_agreement) from already-summed additive counters.

    Python mirror of the `metric_scored`/final-SELECT logic shared by
    level_contributor.sql, level_objective.sql, level_workflow.sql and
    level_project.sql - read those before changing this (and vice versa: a change
    there should be mirrored here). Mutates and returns `out` with the panel columns
    added/overwritten. Every ratio is NaN, never 0, when its denominator is 0 (matches
    the SQL CASE .. THEN NULL guards).
    """
    zeros = pd.Series(0.0, index=out.index)
    tp = out.get("tp", zeros)
    fp = out.get("fp", zeros)
    fn = out.get("fn", zeros)
    weight_total = out.get("weight_total", zeros)
    weight_correct = out.get("weight_correct", zeros)
    jobs_total = out.get("jobs_total", zeros)
    jobs_correct = out.get("jobs_correct", zeros)
    labels_total = out.get("labels_total", zeros)
    labels_exact = out.get("labels_exact", zeros)
    labels_relative = out.get("labels_relative", zeros)

    score_label = _safe_ratio(weight_correct, weight_total)
    score_job = _safe_ratio(jobs_correct, jobs_total)
    # accuracy: COALESCE(score_job, score_label) for halo/audit, score_label otherwise -
    # exactly the level_*.sql ELSE branch of the `score` CASE.
    if str(base).strip().lower() in ("halo", "audit"):
        accuracy = score_job.where(score_job.notna(), score_label)
    else:
        accuracy = score_label

    precision = _safe_ratio(tp, tp + fp)
    recall = _safe_ratio(tp, tp + fn)
    f1 = _safe_ratio(2 * tp, 2 * tp + fp + fn)
    exact_agreement = _safe_ratio(labels_exact, labels_total)
    relative_agreement = _safe_ratio(labels_relative, labels_total)

    panel = {
        "accuracy": accuracy,
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "exact_agreement": exact_agreement,
        "relative_agreement": relative_agreement,
    }

    metric_key = str(metric).strip().lower() if pd.notna(metric) and str(metric).strip() else ""
    score_column = _METRIC_ALIASES.get(metric_key, "accuracy")
    panel["score"] = panel[score_column]

    for col, series in panel.items():
        out[col] = series.values

    return out


def _rollup(df, from_level, to_level, project_metadata):
    """Aggregate a QL DataFrame at `from_level` up to the coarser `to_level`.

    Additive counters are summed (min_count=1 - an all-NULL group stays NULL, never a
    misleading 0). Distinct counters are recomputed exactly via nunique() when the
    identity column is still a literal column at `from_level` (contributors_active,
    objectives_distinct, segments_distinct); otherwise summed as a documented
    overestimate (SUMMABLE_DISTINCT_COUNTERS). The metric panel is recomputed from the
    summed counters by _recompute_metric_panel() - never averaged from `df`'s per-row
    ratios. See the module docstring and the matching level_<to_level>.sql for the
    exact column contract this must reproduce.
    """
    if to_level not in ROLLUP_IDENTITY_COLUMNS:
        raise ValueError(f"_rollup: unsupported target level '{to_level}'")

    df = df.copy()
    # Real identity columns for the target grain (e.g. market for "objective"); empty for workflow/project, which collapse to a single row. A
    # synthetic constant column stands in as the group-by key in that case but is never
    # written to `out` - workflow/project rows carry no extra identity column.
    key_cols = [c for c in ROLLUP_IDENTITY_COLUMNS[to_level] if c in df.columns]
    if key_cols:
        group_key = key_cols
    else:
        df["_rollup_group"] = 0
        group_key = ["_rollup_group"]

    grouped = df.groupby(group_key, dropna=False, sort=False)

    out = pd.DataFrame(index=grouped.size().index)

    # --- identity columns constant within one (project, week) item ---
    for col in ROLLUP_PASSTHROUGH_COLUMNS.get(to_level, ()):
        if col in df.columns:
            out[col] = grouped[col].agg(_first_notna)

    # --- the target grain's own key column(s), if any (skips the synthetic dummy) ---
    for col in key_cols:
        out[col] = out.index.get_level_values(col) if len(key_cols) > 1 else out.index

    # --- carried attribute columns (first non-null / any(), mirrors SQL ANY_VALUE/BOOL_OR) ---
    for col in ROLLUP_CARRY_COLUMNS.get(to_level, ()):
        if col in df.columns:
            out[col] = grouped[col].agg(_first_notna)

    # --- informational PO at a market-keyed grain: the group's single PO, else NA ---
    if to_level in ROLLUP_INFORMATIONAL_PO_LEVELS and "project_objective_id" in df.columns:
        po = grouped.apply(_single_po, include_groups=False)
        out["project_objective_id"] = [p[0] for p in po]
        out["project_objective_name"] = [p[1] for p in po]

    # --- project_objective_target at workflow/project grain: MAX(), not first-non-null -
    #     see ROLLUP_MAX_COLUMNS above for why (multiple objectives, multiple targets,
    #     no arbitrary pick). pandas .max() already skips NaN; an all-NaN group stays NaN. ---
    for col in ROLLUP_MAX_COLUMNS.get(to_level, ()):
        if col in df.columns:
            out[col] = grouped[col].max()

    for col in ROLLUP_BOOL_OR_COLUMNS.get(to_level, ()):
        if col in df.columns:
            out[col] = grouped[col].agg(lambda s: bool(s.fillna(False).any()))

    # --- additive counters: SUM, min_count=1 so an all-NULL group stays NULL ---
    for col in ADDITIVE_COUNTERS:
        if col in df.columns:
            out[col] = grouped[col].agg(lambda s: s.sum(min_count=1))
        else:
            out[col] = np.nan

    # --- distinct counters: exact where the identity column survives at from_level,
    #     summed-as-overestimate otherwise (contributor grain has no contributors_active
    #     column at all - it IS one row per contributor) ---
    if to_level in ("objective", "workflow", "project", "objective_label", "workflow_label", "project_label"):
        if "rater_id" in df.columns:
            out["contributors_active"] = grouped["rater_id"].nunique()
        elif "contributors_active" in df.columns:
            out["contributors_active"] = grouped["contributors_active"].agg(lambda s: s.sum(min_count=1))

    # objectives_distinct counts objective-grain groups, i.e. distinct MARKETS (2026-11).
    if to_level in ("workflow", "project", "workflow_label", "project_label") and "market" in df.columns:
        out["objectives_distinct"] = grouped["market"].nunique()
    elif "objectives_distinct" in df.columns:
        out["objectives_distinct"] = grouped["objectives_distinct"].agg(lambda s: s.sum(min_count=1))

    if to_level in ("project", "project_label"):
        # Guaranteed single-segment by the sibling guard the caller runs before writing
        # this level - literal 1, matching level_project.sql's COUNT(DISTINCT segment).
        out["segments_distinct"] = 1

    if to_level in cfg.QL_LABEL_LEVELS:
        # Label ladder rule: never a job counter (see LABEL_LADDER_NULL_COLUMNS). Nulled
        # BEFORE the panel recompute so score_job has no input and accuracy falls to the
        # label rule for every base, exactly like level_*_label.sql.
        for col in LABEL_LADDER_NULL_COLUMNS:
            out[col] = np.nan

    for col in SUMMABLE_DISTINCT_COUNTERS:
        if col in df.columns:
            out[col] = grouped[col].agg(lambda s: s.sum(min_count=1))

    out = out.reset_index(drop=True)

    base = project_metadata.get("project_base")
    if "pipeline_base" in df.columns:
        found_base = _first_notna(df["pipeline_base"])
        if pd.notna(found_base):
            base = found_base
    metric = project_metadata.get("project_metric")
    if "pipeline_metric" in df.columns:
        found_metric = _first_notna(df["pipeline_metric"])
        if pd.notna(found_metric):
            metric = found_metric

    out = _recompute_metric_panel(out, base, metric)

    out["pipeline_base"] = base
    out["pipeline_metric"] = metric

    # --- objective-only: raters_above_target / raters_evaluated / pct_raters_above_target,
    #     rolled up from contributor's is_above_target (NA when not computable) ---
    if to_level == "objective":
        if "is_above_target" in df.columns:
            def _raters_above(s):
                if s.isna().all():
                    return pd.NA
                # s is object-dtype (True/False/pd.NA): count True, NA counts as
                # False. dropna().astype(bool) avoids the pandas FutureWarning that
                # .fillna(False) raises on object-dtype arrays (downcasting on fillna
                # is deprecated) without changing the count.
                return int(s.dropna().astype(bool).sum())

            out["raters_above_target"] = grouped["is_above_target"].agg(_raters_above).reset_index(drop=True)
            out["raters_evaluated"] = grouped.size().reset_index(drop=True)
            out["pct_raters_above_target"] = [
                (float(above) / evaluated) if pd.notna(above) and evaluated else pd.NA
                for above, evaluated in zip(out["raters_above_target"], out["raters_evaluated"])
            ]
        else:
            out["raters_above_target"] = pd.NA
            out["raters_evaluated"] = pd.NA
            out["pct_raters_above_target"] = pd.NA
    elif to_level in ("workflow", "project"):
        # workflow/project grain: raters_above_target/raters_evaluated are SUMMED from
        # the level immediately below (objective->workflow, workflow->project already
        # carries them forward the same way), not recomputed from is_above_target - that
        # column doesn't exist at these coarser grains. This deliberately deviates from
        # the non-additivity invariant documented in
        # docs/project-objective-plan.md ~L341-343 ("raters_above_target non e'
        # additivo: un contributor su piu' objective viene contato piu' volte") - an
        # explicit user requirement for these two levels specifically. The absolute
        # counts can therefore overestimate when the same rater spans more than one
        # objective/workflow, exactly the same documented trade-off already accepted for
        # SUMMABLE_DISTINCT_COUNTERS above (jobs_distinct, auditors_distinct, ...).
        # pct_raters_above_target, being a ratio of the two summed counts, still lands in
        # [0, 1] regardless of the overestimate.
        if "raters_above_target" in df.columns and "raters_evaluated" in df.columns:
            out["raters_above_target"] = (
                grouped["raters_above_target"].agg(lambda s: s.sum(min_count=1)).reset_index(drop=True)
            )
            out["raters_evaluated"] = (
                grouped["raters_evaluated"].agg(lambda s: s.sum(min_count=1)).reset_index(drop=True)
            )
            out["pct_raters_above_target"] = [
                (float(above) / evaluated) if pd.notna(above) and pd.notna(evaluated) and evaluated else pd.NA
                for above, evaluated in zip(out["raters_above_target"], out["raters_evaluated"])
            ]
        else:
            out["raters_above_target"] = pd.NA
            out["raters_evaluated"] = pd.NA
            out["pct_raters_above_target"] = pd.NA

    # --- columns the engine deliberately never derives - explicit NA, never absent ---
    for col in ROLLUP_EXPLICIT_NA_COLUMNS.get(to_level, ()):
        if col not in out.columns:
            out[col] = pd.NA

    # Same column SET and ORDER as the SQL path for this level (see LEVEL_COLUMN_ORDER):
    # any schema column the rollup could not populate lands as an explicit NA column.
    order = LEVEL_COLUMN_ORDER.get(to_level)
    if order:
        out = out.reindex(columns=list(order))

    return out


def rollup_with_job_fallback(df, from_level, to_level, project_metadata):
    """`_rollup()` plus a job-based score/accuracy fallback, for reshape modules whose
    source is job-grain only (jobs_total/jobs_correct populated, the weight counters -
    weight_total/weight_correct - and the confusion matrix tp/fp/tn/fn deliberately NA
    because the source has no per-label weights and no confusion matrix; labels_total/
    labels_correct MAY be present as reconstructed counts, e.g. the Churchill modules'
    one-label-per-question derivation - they don't feed the multi rule, which divides
    weight_*, so they don't change what this fallback does).

    Why it exists: `_recompute_metric_panel()` is a strict Python mirror of the
    level_*.sql metric rule and must stay that way (a change there must be mirrored in
    the SQL templates, which would alter the semantics for every project of that base).
    That rule gives a job-based fallback - COALESCE(score_job, score_label) - to the
    "halo"/"audit" bases only; for "multi"/"ordm", accuracy is weight_correct/
    weight_total with NO fallback. A base-"multi" project whose preaggregated source
    never carries weight counters (e.g. the three Churchill double-review-agreement
    feeds) therefore rolls up to accuracy=NULL and score=NULL at every derived level,
    even though jobs_correct/jobs_total summed perfectly well.

    This function is the OPT-IN answer: it runs the generic `_rollup()` unchanged
    (grouping, additive counters, exact nunique() distincts, raters_above_target,
    column order - everything stays identical to the SQL contract), then fills
    accuracy/score - and only where they came out NULL - with
    jobs_correct/jobs_total. Semantics: at such a module's declared grain,
    score == accuracy is *defined* as the jobs-weighted mean of the source agreement
    rates (see e.g. the Churchill modules' _generate_contributor); the summed-counter
    ratio sum(jobs_correct)/sum(jobs_total) is exactly that same mean propagated to the
    coarser grain, so no new metric is being invented. `score` is filled alongside
    `accuracy` (not routed through _METRIC_ALIASES) because for a job-grain-only source
    every named metric other than accuracy is not computable (NA panel columns) - the
    job ratio is the only value `score` could honestly take, matching the
    score == accuracy convention those modules already apply at their declared grains.

    Intended to be called from generate_report() under the CASCADE_LEVELS_HANDLED
    protocol (module docstring above): `df` is the finest already-produced ladder
    DataFrame, NOT raw source data. Do NOT use it for sources that do carry real weight
    counters - there the generic `_rollup()` already produces the correct panel, and
    the fallback would only mask a genuine upstream data problem.
    """
    out = _rollup(df, from_level, to_level, project_metadata)
    job_ratio = _safe_ratio(out["jobs_correct"], out["jobs_total"])
    # fillna, never overwrite: a non-NULL panel value means the label counters existed
    # after all, and the _recompute_metric_panel result is then the authoritative one.
    out["accuracy"] = pd.to_numeric(out["accuracy"], errors="coerce").fillna(job_ratio)
    out["score"] = pd.to_numeric(out["score"], errors="coerce").fillna(job_ratio)
    return out
