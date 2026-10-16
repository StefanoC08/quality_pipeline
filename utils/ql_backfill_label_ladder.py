"""One-shot backfill of the label ladder (ql-contributor-label / ql-objective-label /
ql-workflow-label / ql-project-label, 2026-09) for weeks written before it existed.

Two cases, decided per <owner>/<week> under Data_Tables/parquet:

  * eval/SQL-path owner (its `*_ql-eval.parquet` is present): the four levels are
    computed from the eval parquet through the same runner + templates the --ql stage
    uses (levels 1-5 grain from the owner's own parquet; ql-project-label from the
    union of every same-base sibling segment, exactly like ql_sync.process_ql_item).
  * PREAGGREGATED owner (no eval parquet, only ql-* tables): each label level is the
    degenerate label=NULL copy of its already-written twin table
    (preaggregated_engine.derive_label_level_from_twin) - what build_ladder() now
    writes for a module that declares no label grain. A module that DOES declare label
    grains (the Churchill ones) should instead be re-run with
    utils/ql_reprocess_preaggregated.py once its DSL source_grains list them; running
    this first is harmless (the reprocess overwrites).

Scope: owner-weeks that have `*_ql-contributor.parquet` (or `*_ql-project.parquet` for
the mercury-id owner folders) but no `*_ql-contributor-label.parquet` (resp.
`*_ql-project-label.parquet`). Existing label-ladder files are never touched.

    python utils/ql_backfill_label_ladder.py            # dry run
    python utils/ql_backfill_label_ladder.py --apply    # write parquet + csv

Data_Tables is the live, SharePoint-synced tree behind Power BI - run --apply with the
pipeline stopped.
"""
import argparse
import glob
import logging
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pandas as pd

import pipeline_lib.config as cfg
from pipeline_lib.preaggregated_engine import derive_label_level_from_twin, derive_stream_label

logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s: %(message)s")

# Segment-owner label levels, stream_label included (its twin "stream" is a segment-owner
# table too); project_label is handled under the mercury owner.
SEGMENT_LEVELS = tuple(lv for lv in cfg.QL_LABEL_LEVELS if lv not in cfg.QL_PROJECT_GRAIN_LEVELS) + ("stream_label",)


def _tag(level):
    return "ql-" + level.replace("_", "-")


def find_missing():
    """Yields (owner, week, kind) where kind is 'segment' (pipeline_project_id owner,
    levels contributor/objective/workflow_label) or 'project' (mercury owner,
    project_label)."""
    root = cfg.QL_PARQUET_DIR_PATH
    out = []
    for week_dir in sorted(glob.glob(os.path.join(root, "*", "*"))):
        if not os.path.isdir(week_dir):
            continue
        week = os.path.basename(week_dir)
        owner = os.path.basename(os.path.dirname(week_dir))
        has = lambda tag: os.path.exists(os.path.join(week_dir, f"{owner}_{week}_{tag}.parquet"))
        if has("ql-contributor") and not all(has(_tag(lv)) for lv in SEGMENT_LEVELS):
            out.append((owner, week, "segment"))
        if has("ql-project") and not has(_tag("project_label")):
            out.append((owner, week, "project"))
    return out


def _has_eval(owner, week):
    return bool(glob.glob(os.path.join(cfg.QL_PARQUET_DIR_PATH, owner, week, f"{owner}_{week}_*_ql-eval.parquet")))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--apply", action="store_true", help="actually write the files (default: dry run)")
    args = parser.parse_args()

    missing = find_missing()
    print(f"QL parquet root : {cfg.QL_PARQUET_DIR_PATH}")
    print(f"Owner-weeks lacking the label ladder: {len(missing)}")
    by_owner = {}
    for owner, week, kind in missing:
        by_owner.setdefault((owner, kind), []).append(week)
    for (owner, kind), weeks in sorted(by_owner.items()):
        print(f"  {owner} [{kind}]: {len(weeks)} week(s) ({min(weeks)} .. {max(weeks)})")
    if not missing:
        return
    if not args.apply:
        print("\nDry run - nothing written. Re-run with --apply to create the files.")
        return

    # Lazy: ql_sync loads the masterfile and queue at import time.
    import pipeline_lib.pipeline_utils as pu
    from pipeline_lib.ql_sync import write_ql_table, sibling_project_ids, project_list_df
    from pipeline_lib.sql.levels import runner

    def _base_of(pid, owner, week, twin_level):
        """Masterfile base, else the `pipeline_base` frozen into the already-written twin
        table (a segment deprecated/removed from the masterfile after its weeks were
        written still has a base there)."""
        base = pu.get_project_base(pid, project_list_df)
        if base:
            return base
        twin = pd.read_parquet(os.path.join(
            cfg.QL_PARQUET_DIR_PATH, owner, week, f"{owner}_{week}_ql-{twin_level}.parquet"),
            columns=["pipeline_base"])
        found = twin["pipeline_base"].dropna()
        return str(found.iloc[0]) if len(found) else None

    written = failed = 0
    for owner, week, kind in missing:
        try:
            if kind == "segment":
                week_dir = os.path.join(cfg.QL_PARQUET_DIR_PATH, owner, week)
                todo = [lv for lv in SEGMENT_LEVELS
                        if not os.path.exists(os.path.join(week_dir, f"{owner}_{week}_{_tag(lv)}.parquet"))]
                if _has_eval(owner, week):
                    base = _base_of(owner, owner, week, "contributor")
                    res = runner.run_levels(owner, week, base, levels=todo,
                                            consensus_rule=pu.get_project_consensus_rule(owner, project_list_df),
                                            agreement_unit=pu.get_project_agreement_unit(owner, project_list_df))
                    for lv in todo:
                        write_ql_table(res[lv], owner, week, lv)
                    how = "sql"
                else:
                    # PREAGGREGATED owner: replay build_ladder()'s degenerate rules on the
                    # already-written tables. A module with real label grains (Churchill)
                    # has a non-degenerate ql-objective-label on disk already, which
                    # derive_stream_label() prefers for stream_label.
                    def _read(level):
                        path = os.path.join(week_dir, f"{owner}_{week}_{_tag(level)}.parquet")
                        return pd.read_parquet(path) if os.path.exists(path) else None
                    for lv in todo:
                        if lv == "stream_label":
                            derived = derive_stream_label({"objective_label": _read("objective_label"), "stream": _read("stream")})
                            if derived is None:
                                raise RuntimeError("neither ql-objective-label nor ql-stream present to derive stream_label")
                        else:
                            derived = derive_label_level_from_twin(_read(cfg.QL_LABEL_TWIN[lv]), lv)
                        write_ql_table(derived, owner, week, lv, data_origin="preaggregated_rollup")
                    how = "degenerate"
            else:
                # mercury-id owner: find the segments of this project that have eval parquet
                segments = [pid for pid in project_list_df["project_id"].astype(str)
                            if str(project_list_df.loc[project_list_df["project_id"].astype(str) == pid, "mercury_project_id"].iloc[0]) == owner]
                with_eval = [pid for pid in segments if _has_eval(pid, week)]
                if with_eval:
                    base = _base_of(with_eval[0], owner, week, "project")
                    same_base = [pid for pid in with_eval if (pu.get_project_base(pid, project_list_df) or base) == base]
                    rule = pu.get_project_consensus_rule(with_eval[0], project_list_df)
                    unit = pu.get_project_agreement_unit(with_eval[0], project_list_df)
                    same_base = [pid for pid in same_base if pu.get_project_consensus_rule(pid, project_list_df) == rule
                                 and pu.get_project_agreement_unit(pid, project_list_df) == unit]
                    res = runner.run_levels(with_eval[0], week, base, levels=("project_label",),
                                            input_globs=[runner.eval_glob(pid, week) for pid in same_base],
                                            consensus_rule=rule, agreement_unit=unit)
                    write_ql_table(res["project_label"], owner, week, "project_label")
                    how = "sql"
                else:
                    twin = pd.read_parquet(os.path.join(
                        cfg.QL_PARQUET_DIR_PATH, owner, week, f"{owner}_{week}_ql-project.parquet"))
                    write_ql_table(derive_label_level_from_twin(twin, "project_label"), owner, week,
                                   "project_label", data_origin="preaggregated_rollup")
                    how = "degenerate"
            written += 1
            print(f"  ok      {owner} {week} [{kind}/{how}]")
        except Exception as e:  # keep going, report at the end
            failed += 1
            print(f"  FAILED  {owner} {week} [{kind}]: {e}")

    print(f"\nDone: {written} owner-week(s) written, {failed} failed.")


if __name__ == "__main__":
    main()
