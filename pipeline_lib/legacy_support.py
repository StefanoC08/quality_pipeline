"""
=== LEGACY-SUPPORT (TEMPORARY) ===

Regenerates the old `smr-*` and `uqv2-quality-rater` OLAP CSV reports the FROZEN Power BI
dashboard reads, for projects the user has opted into via the masterfile (see
`_legacy_id_for()` below). This whole module - plus the templates in
`pipeline_lib/sql/legacy/` and the single hook in `transform_rawdata.py` - is a temporary
bridge, deliberately isolated from the current QL ladder (Data_Tables/) and from the
AGGREGATE/PREAGGREGATED report path. It exists only so the old dashboard keeps getting fed
while the new one (built on the QL tables) is finished. DELETE IT along with
`pipeline_lib/sql/legacy/` and the transform_rawdata.py hook once the old dashboard is
retired - `grep -rn LEGACY-SUPPORT` finds every piece.

Gating (both are required; either missing = silent no-op, never a warning):
  1. `cfg.LEGACY_EXPORT_ROOT_PATH` (.env `LEGACY_EXPORT_ROOT_PATH`) is set.
  2. The masterfile row for the project has a non-blank `_legacy_id` cell - the bare
     OLD-format id for that project-segment (`<mercury_id>` for segment 0,
     `<mercury_id>n<segment>` for segments >= 1), user-maintained. Unlike the retired
     `_legacy_output_path` column, `_legacy_id` is already the bare id - no
     `<id>_<human name>` splitting needed. The column itself can be entirely absent from
     the workbook (pre-rollout masterfiles): that is tolerated the same as a blank cell,
     feature off, zero warnings - `load_project_info()` only surfaces `_`-prefixed
     columns that exist, so this is a plain `in df.columns` check.
     (The masterfile also has a `_legacy_raw_path` column and `.env` a sibling
     `LEGACY_RAWDATA_ROOT_PATH` - both reserved for a future legacy raw-data INPUT path.
     Neither is read here; do not wire them in as part of this output-side feature.)

Output layout - IDENTICAL to the frozen Export tree's convention (bare legacy id for both
the folder and the filename prefix, per explicit user decision 2026-08-06: new files must
be indistinguishable from the historical ones so the frozen dashboard's queries pick them
up):

    LEGACY_EXPORT_ROOT_PATH/<legacy_id>/<week>/<legacy_id>_<week>_<base>_<report>.csv

Reports generated (per `pipeline_project_target`'s "base"; see REPORTS_BY_BASE below):
    smr-workflow, smr-rater-label, smr-job-label, smr-error-contribution, uqv2-quality-rater
    (all bases), smr-rubric-analysis (halo only - the only base with rubric-penalty
    scoring). uqv2-quality-rater is contributor-grain (one row per rater); its job-grain
    counterpart `uqv2-quality-rater-job` stays OUT OF SCOPE (not requested), same as
    `dmp-*`.

Scope: this module (SQL-template path) only covers the granular (eval-parquet-producing)
transform path, called from transform_rawdata.py. PREAGGREGATED projects (no eval parquet)
are covered by the sibling module `pipeline_lib/legacy_support_preagg.py` instead - same
LEGACY-SUPPORT perimeter, same gating contract (`_legacy_id_for()` below is reused there
directly), same output convention, but a different generation strategy (the PREAGGREGATED
source data has no eval parquet / DuckDB-queryable fact table to template SQL over, so that
module resurrects the per-project Python reshape generators the PREAGGREGATED migration
removed, rather than rendering `sql/legacy/*.sql`). See that module's docstring for the
per-project coverage (Churchill x3, Stonecoal; Teapot is smr-workflow only - no rater
identity in its source, same as it always was).

Target: the old pipeline injected a scalar `{target}` SQL placeholder. None of the
recovered templates actually reference `{target}` in their body (verified against git
history) - they all read the per-row `pipeline_project_target` eval column instead,
which is ALREADY frozen at transform time from the masterfile target with a `None`
fallback (`pipeline_utils.convert_to_eval` / `get_project_metadata`). So this module does
not inject a target at all; whatever's already in the eval parquet is what the templates
see. That is exactly the "masterfile fallback, else NULL" behaviour the stub calls for.

Renderer: reuses `pipeline_lib.sql.levels.runner.render_strict` (fails loudly on an unknown
placeholder) and `runner.eval_glob` (identical glob the QL stage uses to find an item's eval
parquet) - no SafeDict, no new renderer.
"""
import glob as glob_module
import logging
import os

import duckdb
import pandas as pd

import pipeline_lib.config as cfg
import pipeline_lib.pipeline_utils as pu
from pipeline_lib.sql.levels.runner import render_strict, eval_glob

logger = logging.getLogger(__name__)

TEMPLATE_DIR = os.path.join(os.path.dirname(__file__), "sql", "legacy")

# Which reports apply to which project base. smr-rubric-analysis only exists for
# halo (rubric-penalty scoring) - matches the old olap_sync.py loop's explicit skip.
# uqv2-quality-rater (contributor grain) applies to all four bases; its job-grain
# counterpart is out of scope (see module docstring).
REPORTS_BY_BASE = {
    "halo":  ("smr-workflow", "smr-rater-label", "smr-job-label", "smr-error-contribution", "smr-rubric-analysis", "uqv2-quality-rater"),
    "audit": ("smr-workflow", "smr-rater-label", "smr-job-label", "smr-error-contribution", "uqv2-quality-rater"),
    "multi": ("smr-workflow", "smr-rater-label", "smr-job-label", "smr-error-contribution", "uqv2-quality-rater"),
    "ordm":  ("smr-workflow", "smr-rater-label", "smr-job-label", "smr-error-contribution", "uqv2-quality-rater"),
}

# Module-level, lazy-loaded: only read once LEGACY_EXPORT_ROOT_PATH is confirmed set (see
# generate_legacy_reports), and only once per process after that (mirrors the module-level
# `project_list_df` pattern already used by transform_rawdata.py / objective_cache.py /
# project_lookup.py - this is an independent copy, the shared loader is untouched).
_registry_df = None


def _get_registry():
    global _registry_df
    if _registry_df is None:
        _registry_df = pu.load_project_info(cfg.PROJECT_INFO_FILE_PATH, active_only=False)
    return _registry_df


def _legacy_id_for(project_id: str):
    """Return the masterfile `_legacy_id` value for this project-segment, or None if the
    column is absent, blank, or the project isn't found - all silent (no warning): this is
    a fully opt-in feature, most rows are expected to have nothing here.

    Unlike the retired `_legacy_output_path` column, `_legacy_id` is already the bare
    legacy id (e.g. 'a01Hs00001ocUa3IAE' or 'a01Hs00001ocUZnIAMn2') - no splitting needed,
    just strip() + blank->None."""
    df = _get_registry()
    if "legacy_id" not in df.columns:
        return None
    match = df.loc[df["project_id"] == project_id, "legacy_id"]
    if match.empty:
        return None
    value = match.iloc[0]
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    value = str(value).strip()
    return value or None


def _write_csv_atomic(df: pd.DataFrame, path: str) -> None:
    tmp_path = path + ".tmp"
    df.to_csv(tmp_path, index=False)
    os.replace(tmp_path, path)


def write_report_csv(df: pd.DataFrame, legacy_id: str, week_iso: str, base: str, report_name: str) -> str:
    """Write one legacy report CSV using the shared naming/layout convention:

        LEGACY_EXPORT_ROOT_PATH/<legacy_id>/<week_iso>/<legacy_id>_<week_iso>_<base>_<report_name>.csv

    atomically (.tmp + os.replace). Returns the path written. The single naming/write
    path for BOTH LEGACY-SUPPORT generation strategies - this (SQL-template) module and
    `legacy_support_preagg.py` - so the on-disk convention lives in exactly one place."""
    out_dir = os.path.join(cfg.LEGACY_EXPORT_ROOT_PATH, legacy_id, week_iso)
    os.makedirs(out_dir, exist_ok=True)
    out_name = f"{legacy_id}_{week_iso}_{base}_{report_name}.csv"
    out_path = os.path.join(out_dir, out_name)
    _write_csv_atomic(df, out_path)
    return out_path


def _template_path(report_name: str, base: str) -> str:
    return os.path.join(TEMPLATE_DIR, f"{report_name.replace('-', '_')}_{base}.sql")


def generate_legacy_reports(project_id: str, week_str, project_metadata: dict) -> dict:
    """Regenerate the smr-*/uqv2-quality-rater legacy CSV reports for one (project, week),
    best-effort.

    No-op (result["status"] == "skipped") when: LEGACY_EXPORT_ROOT_PATH isn't configured,
    the project has no (or a blank) `_legacy_id` cell, or no eval parquet exists yet for
    this project/week. Never raises for those cases. SQL/IO errors during a single report
    are caught per-report (recorded in result["reports"][name] == "error") so one bad
    template doesn't take down the other reports for the same item; callers should still
    wrap this call broadly (see the transform_rawdata.py hook) since this is a best-effort
    bridge to a dashboard being retired, not a stage that may fail an item.

    Returns a dict: {"status": "skipped"|"ok"|"error", "reason": str|None,
    "reports": {report_name: row_count | "error"}}.
    """
    result = {"status": "skipped", "reason": None, "reports": {}}

    if not cfg.LEGACY_EXPORT_ROOT_PATH:
        result["reason"] = "LEGACY_EXPORT_ROOT_PATH not configured"
        return result

    legacy_dir = _legacy_id_for(project_id)
    if not legacy_dir:
        result["reason"] = "no _legacy_id for this project (column absent/blank/project not found)"
        return result

    base = (project_metadata or {}).get("project_base")
    if base not in REPORTS_BY_BASE:
        result["status"] = "error"
        result["reason"] = f"unknown/unsupported project_base {base!r}"
        logger.warning("[LEGACY-SUPPORT] %s: %s", project_id, result["reason"])
        return result

    week_ts = pd.to_datetime(week_str, errors="coerce")
    if pd.isna(week_ts):
        result["status"] = "error"
        result["reason"] = f"invalid reporting week {week_str!r}"
        logger.warning("[LEGACY-SUPPORT] %s: %s", project_id, result["reason"])
        return result
    week_iso = week_ts.strftime("%Y-%m-%d")

    matched = glob_module.glob(eval_glob(project_id, week_str))
    if not matched:
        result["reason"] = f"no eval parquet found for {project_id} / {week_iso}"
        return result

    glob_list_sql = ", ".join("'" + p.replace("\\", "/").replace("'", "''") + "'" for p in matched)
    read_expr = f"read_parquet([{glob_list_sql}], union_by_name=true)"

    con = duckdb.connect()
    try:
        con.execute(f"CREATE OR REPLACE TEMP VIEW legacy_eval_input AS SELECT * FROM {read_expr}")
        params = {"input_path": "legacy_eval_input"}

        for report_name in REPORTS_BY_BASE[base]:
            template_path = _template_path(report_name, base)
            try:
                template_text = open(template_path, "r", encoding="utf-8").read()
                sql = render_strict(template_text, params, os.path.basename(template_path))
                report_df = con.execute(sql).df()
            except Exception as e:
                logger.warning(
                    "[LEGACY-SUPPORT] report %s (base %s) failed for %s / %s: %s",
                    report_name, base, project_id, week_iso, e,
                )
                result["reports"][report_name] = "error"
                continue

            write_report_csv(report_df, legacy_dir, week_iso, base, report_name)
            result["reports"][report_name] = len(report_df)
    finally:
        con.close()

    result["status"] = "ok" if any(v != "error" for v in result["reports"].values()) else "error"
    return result
