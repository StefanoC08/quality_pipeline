"""PREAGGREGATED transform path: projects with no granular data.

Routed from transform_rawdata.process_item() when the DSL `module` key is "PREAGGREGATED"
(the legacy DSL value "AGGREGATE" is canonicalised to this before dispatch - see
process_item()). These projects never produce eval parquet: for each source grain
declared in module_config.source_grains (fallback: the legacy key aggregation_levels,
same shape - a per-level {"file_pattern": ...} mapping), this module re-globs whatever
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
  - A cfg.QL_SQL_ONLY_LEVELS member (e.g. "stream") is declare-only: if the module's own
    source_grains produces it, it is written as-is exactly like a standard declared
    level; if not, it stays silently absent - never derived by the generic rollup (in
    either direction) and never used as a rollup source for the standard chain, because
    PO<->rating_queue is many-to-many, not a coarsening (see level_stream.sql). This is
    true regardless of which engine (SQL or PREAGGREGATED) would be deriving it - the
    limitation is topological, not "PREAGGREGATED can't have queue data" (a future
    PREAGGREGATED source legitimately might).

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
from pipeline_lib.lookups import objective_cache

RAWDATA_BASE_DIR = cfg.RAWDATA_ROOT_PATH

logger = logging.getLogger(__name__)


# Name of the opt-in module attribute described in the module docstring above.
CASCADE_LEVELS_HANDLED_ATTR = "CASCADE_LEVELS_HANDLED"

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
    "objective": ("project_objective_id",),
    "workflow": (),
    "project": (),
}

# Extra attribute columns carried through a rollup (first non-null value in the group -
# the Python mirror of the SQL ANY_VALUE()/MAX() used for the same columns), keyed by
# target level. market_overridden is boolean and uses "any" instead (mirrors BOOL_OR).
# "contributor" carries project_objective_id/name/market too (level_contributor.sql picks
# them with MAX(), NOT as a group-by key - a rater can only belong to one objective in
# practice, but the SQL doesn't group on it, so neither does this).
ROLLUP_CARRY_COLUMNS = {
    "contributor": ("project_objective_id", "project_objective_name", "market", "project_objective_target"),
    "objective": ("project_objective_name", "market", "project_objective_target"),
}
ROLLUP_BOOL_OR_COLUMNS = {
    "contributor": ("market_overridden",),
    "objective": ("market_overridden",),
}

# project_objective_target at "workflow"/"project" grain: a workflow (segment) or a
# whole project spans multiple objectives with potentially different targets, so
# "first non-null" (_first_notna, used by ROLLUP_CARRY_COLUMNS above at the
# "objective" grain, where the group IS a single objective) would be an arbitrary pick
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


def _attach_resolution_detail(transform_info, resolver, resolution, market_resolution):
    """Fold an ObjectiveResolver.stop_recording() capture AND/OR an
    objective_cache.stop_market_recording() capture into transform_info's own "etl"
    sub-dict, in the exact shape transform_rawdata.generate_report() already knows how
    to write out as the *_po-resolution_<ts>.jsonl traceability file (see
    transform_rawdata.apply_objective_mapping on the granular/eval path and
    objective_cache.build_resolution_detail/build_market_resolution_detail for the two
    entry shapes - "resolution_kind" tells them apart in the same file). Generalises
    that file to every PREAGGREGATED reshape module without requiring any of them to
    change: whichever resolution mechanism a module actually calls while recording is
    active - the rater/queue waterfall (the three Churchill modules and the Stonecoal
    /Restricted Topics module), the market-only lookup (Teapot), both, or neither -
    gets captured transparently. No-op when nothing was resolved either way."""
    detail = []
    if resolution:
        detail.extend(objective_cache.build_resolution_detail(resolver, resolution))
    if market_resolution:
        detail.extend(objective_cache.build_market_resolution_detail(market_resolution))
    if detail:
        transform_info.setdefault("etl", {})["objective_resolution_detail"] = detail


def process_preaggregated_item(item, project_metadata):
    """Handles a transformation_queue item for a project whose DSL module is
    "PREAGGREGATED" (canonicalised from the legacy "AGGREGATE" value upstream).

    See the module docstring for the full source_grains / cascade / rollup contract.
    """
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
        return False, process_item_dict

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
        # contracts): PREAGGREGATED reshape modules expose generate_report(), granular
        # ADHOC modules expose transform().
        module_name = pu.resolve_project_module("pipeline_lib.project_transformers", project_id)
        report_module = importlib.import_module(module_name)
    except ImportError as e:
        logger.error(f"Failed to load preaggregated transformer for project '{project_id}': {e}")
        process_item_dict["transform_info"] = {"transform_error": f"preaggregated_module_not_found: {e}"}
        return False, process_item_dict

    # Recording starts before the module runs at all and is harvested once, after the
    # whole ladder (declared + cascaded levels) is built - same per-item scope as
    # apply_objective_mapping's `resolved` dict on the granular path. get_resolver()
    # returns the identical cached instance the reshape module's own
    # objective_cache.get_resolver(project_id) call will get (keyed by
    # (mercury_id, cache-file mtime)), so this observes its resolve() calls without
    # the module doing anything differently. Two independent resolution mechanisms
    # exist across current reshape modules - the rater/queue waterfall (resolve()) and
    # the market-only lookup (lookup_objective_for_market(), e.g. Teapot, which never
    # touches the resolver at all) - so both are recorded; a module that uses neither,
    # one, or the other leaves the corresponding capture empty - see
    # _attach_resolution_detail.
    resolver = objective_cache.get_resolver(project_id)
    resolver.start_recording()
    objective_cache.start_market_recording()

    combined_by_pattern = {}

    def get_combined_df(file_pattern):
        if file_pattern not in combined_by_pattern:
            matches = sorted(glob.glob(os.path.join(week_folder, file_pattern)))
            daily_dfs = []
            for match in matches:
                try:
                    daily_dfs.append(pu.load_df_from_filepath(match, sheet_name=sheet_name))
                except Exception as e:
                    logger.warning(f"Could not load preaggregated source file {match}: {e}")
            combined_by_pattern[file_pattern] = (
                pd.concat(daily_dfs, ignore_index=True) if daily_dfs else pd.DataFrame()
            )
        return combined_by_pattern[file_pattern]

    declared = {}
    try:
        for level, level_config in source_grains.items():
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
            if report_df is None or report_df.empty:
                logger.info(
                    f"Empty level '{level}' produced for project {project_id}, "
                    f"week {data_week_str} - skipping"
                )
                continue
            declared[level] = report_df
    except Exception as e:
        resolver.stop_recording()
        objective_cache.stop_market_recording()
        logger.error(f"Error generating preaggregated reports for project {project_id}: {e}")
        process_item_dict["transform_info"] = {"transform_error": f"{e}"}
        return False, process_item_dict

    if not declared:
        resolution = resolver.stop_recording()
        market_resolution = objective_cache.stop_market_recording()
        logger.info(f"No preaggregated reports produced yet for project {project_id} - week {data_week_str}")
        process_item_dict["transform_info"] = {
            "project_id": project_id,
            "project_name": project_metadata.get("project_name"),
        }
        _attach_resolution_detail(process_item_dict["transform_info"], resolver, resolution, market_resolution)
        process_item_dict["content_weeks"] = [data_week_str]
        process_item_dict["output_filenames"] = []
        return True, process_item_dict

    try:
        ladder, origins = build_ladder(declared, project_id, data_week_str, project_metadata, report_module)
    except Exception as e:
        resolver.stop_recording()
        objective_cache.stop_market_recording()
        logger.error(f"Error building QL ladder for project {project_id}: {e}")
        process_item_dict["transform_info"] = {"transform_error": f"ladder_build_failed: {e}"}
        return False, process_item_dict

    # Harvested once the whole ladder is built (declared + cascaded levels) - see the
    # start_recording() call above.
    resolution = resolver.stop_recording()
    market_resolution = objective_cache.stop_market_recording()

    # Lazy import: keeps ql_sync (and its own imports) out of the PREAGGREGATED import
    # path until a project actually produces a real QL-ladder table.
    from pipeline_lib.ql_sync import write_ql_table, sibling_project_ids, mercury_id_of

    output_filenames = []
    for level, level_df in ladder.items():
        if level == "project":
            siblings = [s for s in sibling_project_ids(project_id) if s != project_id]
            if siblings:
                logger.warning(
                    "Skipping ql-project for %s: sibling segment(s) %s present - the SQL "
                    "path (ql_sync.process_ql_item) recomputes this level from every "
                    "segment on its own schedule; writing it here would race that shared "
                    "file.", project_id, siblings,
                )
                continue
            owner_id = mercury_id_of(project_id)
        else:
            owner_id = project_id

        write_ql_table(level_df, owner_id, data_week_str, level, data_origin=origins[level])
        output_filenames.append(f"{owner_id}_{data_week_str}_ql-{level}")

    process_item_dict["transform_info"] = {
        "project_id": project_id,
        "project_name": project_metadata.get("project_name"),
    }
    _attach_resolution_detail(process_item_dict["transform_info"], resolver, resolution, market_resolution)
    process_item_dict["content_weeks"] = [data_week_str]
    process_item_dict["output_filenames"] = output_filenames

    return True, process_item_dict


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

    for level in cfg.ALL_QL_LEVELS:
        if level in declared:
            ladder[level] = declared[level]
            origins[level] = "preaggregated"
            # Only the standard chain (cfg.QL_LEVELS) feeds the rollup cursor - a
            # declare-only level (e.g. "stream", cfg.QL_SQL_ONLY_LEVELS) sits outside the
            # finest-to-coarsest chain (PO<->rating_queue is many-to-many, not a
            # coarsening - see level_stream.sql), so it must never become the base a
            # standard level rolls up from, even when a module happens to provide it.
            if level in cfg.QL_LEVELS:
                last_available_level = level
                last_available_df = declared[level]
            continue

        if level not in cfg.QL_LEVELS:
            # Declare-only level not provided by this module: never derived by the
            # generic rollup (same many-to-many reason as above) - stays absent,
            # silently, no below_grain warning (the common case - no module declares
            # these today).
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


def _first_notna(series):
    notna = series.dropna()
    return notna.iloc[0] if len(notna) else pd.NA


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
    # Real identity columns for the target grain (e.g. project_objective_id for
    # "objective"); empty for workflow/project, which collapse to a single row. A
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
    if to_level in ("objective", "workflow", "project"):
        if "rater_id" in df.columns:
            out["contributors_active"] = grouped["rater_id"].nunique()
        elif "contributors_active" in df.columns:
            out["contributors_active"] = grouped["contributors_active"].agg(lambda s: s.sum(min_count=1))

    if to_level in ("workflow", "project") and "project_objective_id" in df.columns:
        out["objectives_distinct"] = grouped["project_objective_id"].nunique()
    elif "objectives_distinct" in df.columns:
        out["objectives_distinct"] = grouped["objectives_distinct"].agg(lambda s: s.sum(min_count=1))

    if to_level == "project":
        # Guaranteed single-segment by the sibling guard the caller runs before writing
        # this level - literal 1, matching level_project.sql's COUNT(DISTINCT segment).
        out["segments_distinct"] = 1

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
    source is job-grain only (jobs_total/jobs_correct populated, every label counter -
    labels_*/weight_*/tp/fp/tn/fn - deliberately NA because the source has no per-label
    breakdown and no confusion matrix).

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
    DataFrame, NOT raw source data. Do NOT use it for sources that do carry real label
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
