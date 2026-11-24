"""Runner for the QL level tables (the 6-level granularity ladder).

Renders and executes the templates in this folder against the week's eval parquet:

    fact_<base>.sql   -> TEMP TABLE fact      (post-consensus, one row per job x rater x label)
    fact_job.sql      -> TEMP TABLE fact_job  (job x rater grain)
    level_<level>.sql -> one DataFrame per level

Every level is computed independently from the fact tables - never from the previous
level - because distinct counts are not additive (docs/project-objective-plan.md §3.3).

The renderer RAISES on unknown placeholders: a typo'd placeholder must fail loudly, not
degrade into silently-malformed SQL (the failure mode of the retired SafeDict renderer).
"""
import glob
import logging
import os
import string
from pathlib import Path

import duckdb
import pandas as pd

import pipeline_lib.config as cfg
import pipeline_lib.lookups.market_resolution as market_resolution
import pipeline_lib.lookups.objective_cache as objective_cache

logger = logging.getLogger(__name__)

TEMPLATE_DIR = Path(__file__).parent

# Levels currently implemented; extended as the level_* templates land. Includes
# QL_SQL_ONLY_LEVELS (e.g. "stream") - levels that exist only on this SQL path and are
# deliberately absent from cfg.QL_LEVELS so preaggregated_engine.build_ladder() never
# tries to cascade-derive them for PREAGGREGATED projects.
IMPLEMENTED_LEVELS = tuple(
    level for level in cfg.ALL_QL_LEVELS if (TEMPLATE_DIR / f"level_{level}.sql").exists()
)

KNOWN_BASES = ("halo", "multi", "audit", "ordm")

# Consensus rule of the multi-review fact derivation (DSL key `consensus_rule`). Only
# fact_ordm.sql honours "plurality"; the other templates ignore the parameter.
# "precomputed" (ordm only): the transformer supplies the consensus of each (job, label) in
# `auditor_response` - for projects whose consensus spans weeks/files (fact_ordm only ever
# sees one reporting week) or follows a rule the SQL doesn't implement.
CONSENSUS_RULES = ("majority", "plurality", "plurality_median", "precomputed")

# Unit of agreement (DSL key `agreement_unit`): "label" (default) = label-based scores; "job" =
# a job agrees only when every label agrees (job_override_score from fact_ordm.sql, score becomes
# jobs_correct/jobs_total). Only meaningful for base ordm.
AGREEMENT_UNITS = ("label", "job")


class TemplateRenderError(ValueError):
    """A template references a placeholder the runner did not provide."""


def render_strict(template_text: str, params: dict, template_name: str = "<template>") -> str:
    """format()-style rendering that raises on missing placeholders instead of leaving
    them in the SQL as literal text (the failure mode SafeDict made silent)."""
    fields = {field for _, field, _, _ in string.Formatter().parse(template_text) if field}
    missing = fields - params.keys()
    if missing:
        raise TemplateRenderError(
            f"{template_name}: no value provided for placeholder(s) {sorted(missing)}"
        )
    return template_text.format(**{k: params[k] for k in fields})


def _load_template(name: str) -> str:
    path = TEMPLATE_DIR / name
    return path.read_text(encoding="utf-8")


def eval_glob(project_id: str, reporting_week: str) -> str:
    """Same 3-part contract as the transform stage writes: <project>/<week>/<project>_<week>_*_ql-eval.parquet"""
    week_str = pd.to_datetime(reporting_week, errors="coerce").strftime("%Y-%m-%d")
    return os.path.join(
        cfg.EVAL_PARQUET_DIR_PATH, project_id, week_str, f"{project_id}_{week_str}_*_ql-eval.parquet"
    )


def _sql_literal_number(value) -> str:
    """Render an optional numeric parameter as a SQL literal (NULL when absent)."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return "NULL"
    return repr(float(value))


# Columns frozen at transform time; parquet written before they existed lacks them
# entirely (union_by_name only NULL-fills when at least one file in the glob has the
# column), so the input view adds them as typed NULLs to keep the fact templates
# schema-stable.
FROZEN_COLUMNS = {
    "project_objective_id": "VARCHAR",
    "project_objective_name": "VARCHAR",
    "market": "VARCHAR",
    "market_overridden": "BOOLEAN",
}


def _create_input_view(con: duckdb.DuckDBPyConnection, read_expr: str) -> None:
    present = {row[0] for row in con.execute(f"DESCRIBE SELECT * FROM {read_expr}").fetchall()}
    padding = "".join(
        f", NULL::{sql_type} AS {col}"
        for col, sql_type in FROZEN_COLUMNS.items()
        if col not in present
    )
    con.execute(f"CREATE OR REPLACE TEMP VIEW eval_input AS SELECT *{padding} FROM {read_expr}")


TARGET_MAP_DTYPES = {"market": "string", "target": "float64", "target_source": "string"}


def _register_maps(con: duckdb.DuckDBPyConnection, project_id: str, objective_targets=None,
                   target_project_ids=None, reporting_week=None) -> None:
    """Expose the lookup views the templates join on.

    obj_map / market_map (objective cache, Mercury-era): fallback ONLY for old parquet
    written before the objective/market columns were frozen - the primary path is the
    transform-time frozen column.

    target_map (market, target, target_source): per-(project, market) quality targets
    from market_resolution.target_map_df (Falcon -> DSL `objective_targets` -> frozen
    Mercury backup), resolved at QL time, never frozen into eval. `target_project_ids`
    are the pipeline segment ids whose targets apply (the cross-segment project grain
    passes every sibling in its union); the markets present in eval_input are passed as
    extra markets so the DSL "*" default reaches markets no other source knows about.
    `reporting_week` selects the Falcon target valid for that week (start/end interval,
    else the nearest one), so a reprocessed past week keeps its own target.
    Always registered with its 3 typed columns, even when empty (DuckDB needs the schema)."""
    con.register("obj_map", objective_cache.contributor_map_df(project_id))
    con.register("market_map", objective_cache.market_map_df(project_id))
    markets = [row[0] for row in con.execute(
        "SELECT DISTINCT market FROM eval_input WHERE market IS NOT NULL AND market <> ''").fetchall()]
    targets = market_resolution.target_map_df(
        list(target_project_ids) if target_project_ids else [project_id], objective_targets, markets=markets,
        as_of=pd.to_datetime(reporting_week, errors="coerce") if reporting_week else None)
    targets = targets.reindex(columns=list(TARGET_MAP_DTYPES)).astype(TARGET_MAP_DTYPES)
    con.register("target_map", targets)


def run_levels(
    project_id: str,
    reporting_week: str,
    base: str,
    fallback_target=None,
    levels=None,
    input_globs=None,
    consensus_rule="majority",
    agreement_unit="label",
    objective_targets=None,
    target_project_ids=None,
):
    """Compute the QL tables for one (project, week).

    Returns {level: DataFrame}, or None when no eval parquet matches the glob (the
    caller decides how to mark that - e.g. AGGREGATE projects have no parquet at all).
    `input_globs` overrides the default single-project glob (used by the cross-segment
    project level, which unions sibling segments). `target_project_ids` (default
    [project_id]) are the segment ids whose per-market targets apply - the cross-segment
    project grain passes every sibling of its union.
    Raises on template/SQL errors - a failed level must fail the item, not vanish.
    """
    if base not in KNOWN_BASES:
        raise ValueError(f"unknown base '{base}' (expected one of {KNOWN_BASES})")
    if consensus_rule not in CONSENSUS_RULES:
        raise ValueError(f"unknown consensus_rule '{consensus_rule}' (expected one of {CONSENSUS_RULES})")
    if agreement_unit not in AGREEMENT_UNITS:
        raise ValueError(f"unknown agreement_unit '{agreement_unit}' (expected one of {AGREEMENT_UNITS})")
    if consensus_rule == "precomputed" and base != "ordm":
        raise ValueError(f"consensus_rule 'precomputed' is only supported for base 'ordm' (got '{base}')")
    if agreement_unit == "job" and base != "ordm":
        raise ValueError(f"agreement_unit 'job' is only supported for base 'ordm' (got '{base}')")

    globs = list(input_globs) if input_globs else [eval_glob(project_id, reporting_week)]
    per_pattern_matches = [(pattern, glob.glob(pattern)) for pattern in globs]
    matched = [path for _, paths in per_pattern_matches for path in paths]
    if not matched:
        logger.warning("No eval parquet for project %s week %s (glob: %s)", project_id, reporting_week, globs)
        return None

    # DuckDB's read_parquet([...]) raises IOException if ANY single pattern in the list
    # resolves to zero files (e.g. a ql-project union across sibling segments where one
    # segment hasn't produced eval parquet for this week yet) - so the union is built
    # only from patterns that matched at least one file; the all-zero case above is
    # unaffected (still a clean `None` return).
    resolved_globs = [pattern for pattern, paths in per_pattern_matches if paths]
    skipped_globs = [pattern for pattern, paths in per_pattern_matches if not paths]
    if skipped_globs:
        for pattern in skipped_globs:
            logger.warning(
                "%s: no eval parquet for this week - excluded from this run's union; "
                "converges when it arrives.", pattern,
            )

    glob_list_sql = ", ".join("'" + p.replace("\\", "/").replace("'", "''") + "'" for p in resolved_globs)
    read_expr = f"read_parquet([{glob_list_sql}], union_by_name=true)"

    params = {
        "input_path": "eval_input",
        "base": base,
        "fallback_target": _sql_literal_number(fallback_target),
        "consensus_rule": consensus_rule,
        "agreement_unit": agreement_unit,
        # SQL boolean shared by every level template: score/accuracy use the job-based rule
        # (COALESCE(score_job, score_label)) instead of the label-based one.
        "job_score_base": "TRUE" if (base in ("halo", "audit") or agreement_unit == "job") else "FALSE",
    }

    requested = tuple(levels) if levels else IMPLEMENTED_LEVELS
    unknown = [lv for lv in requested if lv not in cfg.ALL_QL_LEVELS]
    if unknown:
        raise ValueError(f"unknown level(s) {unknown} (expected among {cfg.ALL_QL_LEVELS})")

    con = duckdb.connect()
    try:
        _create_input_view(con, read_expr)
        _register_maps(con, project_id, objective_targets, target_project_ids, reporting_week)

        fact_sql = render_strict(_load_template(f"fact_{base}.sql"), params, f"fact_{base}.sql")
        con.execute(f"CREATE OR REPLACE TEMP TABLE fact AS {fact_sql}")

        fact_job_sql = render_strict(_load_template("fact_job.sql"), params, "fact_job.sql")
        con.execute(f"CREATE OR REPLACE TEMP TABLE fact_job AS {fact_job_sql}")

        results = {}
        for level in requested:
            name = f"level_{level}.sql"
            level_sql = render_strict(_load_template(name), params, name)
            results[level] = con.execute(level_sql).df()
            logger.debug("ql level %s: %d rows (project %s week %s)", level, len(results[level]), project_id, reporting_week)
        return results
    finally:
        con.close()
