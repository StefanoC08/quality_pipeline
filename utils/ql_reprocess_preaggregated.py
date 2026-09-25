"""Re-run the PREAGGREGATED transform for already-transformed (project, week) items.

Use case (2026-09): a reshape module's output contract changed - e.g. the Churchill
modules now reconstruct labels_total/labels_correct - and the historical QL tables
should reflect it. PREAGGREGATED items carry no eval parquet and the engine is
idempotent (it re-globs the raw week folder and rewrites every ladder level through
ql_sync.write_ql_table), so the cleanest backfill is simply to run
preaggregated_engine.process_preaggregated_item again for each distinct (project,
data_week) found in the transformation queue - WITHOUT touching the queue rows
themselves (they stay transformed / ql_sync="aggregate", exactly as before).

    python utils/ql_reprocess_preaggregated.py --project a01Hs00001q1a2uIAA-0            # dry run
    python utils/ql_reprocess_preaggregated.py --project a01Hs00001q1a2uIAA-0 --apply
    python utils/ql_reprocess_preaggregated.py --project A --project B --since 2026-05-01 --apply

Overwrites the existing ql-* parquet+csv of those weeks under Data_Tables (the live,
SharePoint-synced tree behind Power BI) - run --apply with the pipeline stopped. Weeks
whose raw folder no longer exists (archived) are reported and skipped.
"""
import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pandas as pd

import pipeline_lib.config as cfg
import pipeline_lib.pipeline_utils as pu

logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s: %(message)s")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--project", action="append", required=True, help="pipeline project id (repeatable)")
    parser.add_argument("--since", default=None, help="only weeks >= this date (YYYY-MM-DD)")
    parser.add_argument("--apply", action="store_true", help="actually re-run (default: dry run)")
    args = parser.parse_args()

    queue = pd.read_csv(cfg.QUEUE_TRANSFORMATION_FILE_PATH, dtype=str, keep_default_na=False)
    rows = queue[
        queue["project_id"].isin(args.project)
        & (queue["transform_status"] == "transformed")
        & (queue["ql_sync"] == "aggregate")
    ]
    # The queue's data_week column mixes '%Y-%m-%d' with the older US '%m/%d/%Y' (Excel
    # round-trips) - a single-format parse silently drops half the weeks as NaT.
    def _parse_week(value):
        for fmt in ("%Y-%m-%d", "%m/%d/%Y"):
            try:
                return pd.to_datetime(value, format=fmt)
            except (ValueError, TypeError):
                continue
        return pd.NaT

    weeks = (
        rows.assign(data_week=rows["data_week"].map(_parse_week))
        .dropna(subset=["data_week"])[["project_id", "data_week"]]
        .drop_duplicates()
        .sort_values(["project_id", "data_week"])
    )
    if args.since:
        weeks = weeks[weeks["data_week"] >= pd.Timestamp(args.since)]

    print(f"Queue file : {cfg.QUEUE_TRANSFORMATION_FILE_PATH}")
    print(f"Items      : {len(weeks)} distinct (project, week) pair(s)")
    for pid, g in weeks.groupby("project_id"):
        print(f"  {pid}: {len(g)} week(s) ({g['data_week'].min():%Y-%m-%d} .. {g['data_week'].max():%Y-%m-%d})")
    if weeks.empty:
        return
    if not args.apply:
        print("\nDry run - nothing re-run. Re-run with --apply to rewrite those weeks' QL tables.")
        return

    # Lazy: these load the masterfile / queue at import time.
    import pipeline_lib.preaggregated_engine as eng

    project_list = pu.load_project_info(cfg.PROJECT_INFO_FILE_PATH, active_only=False)
    ok = failed = 0
    for _, r in weeks.iterrows():
        pid, week = r["project_id"], r["data_week"]
        metadata = pu.get_project_metadata(pid, project_list)
        item = {"project_id": pid, "data_week": week.strftime("%Y-%m-%d")}
        success, info = eng.process_preaggregated_item(item, metadata)
        outputs = info.get("output_filenames", [])
        err = (info.get("transform_info") or {}).get("transform_error")
        if success and outputs:
            ok += 1
            print(f"  ok      {pid} {week:%Y-%m-%d}: {len(outputs)} table(s)")
        elif success:
            print(f"  nothing {pid} {week:%Y-%m-%d}: no source files produced a level (raw folder empty/archived?)")
        else:
            failed += 1
            print(f"  FAILED  {pid} {week:%Y-%m-%d}: {err}")

    print(f"\nDone: {ok} rewritten, {failed} failed, {len(weeks) - ok - failed} produced nothing.")


if __name__ == "__main__":
    main()
