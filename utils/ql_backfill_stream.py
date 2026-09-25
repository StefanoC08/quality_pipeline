"""One-shot backfill for ql-stream on PREAGGREGATED projects (2026-09).

Until 2026-09, preaggregated_engine.build_ladder() left ql-stream absent whenever a
reshape module didn't declare "stream" - so every PREAGGREGATED project (Churchill x3,
Teapot -1, Stonecoal) has weeks with ql-objective but no ql-stream, while every eval
project carries one (with a NULL rating_queue_name when its transformer has no queue
signal). build_ladder() now writes the degenerate queue-less cut of ql-objective in that
case; this script creates the same file for the historical weeks, straight from each
week's already-written ql-objective parquet, through the very same
`derive_stream_from_objective()` + `ql_sync.write_ql_table()` pair the engine uses, so
the result is indistinguishable from a fresh transform.

Scope: every <owner>/<week> under Data_Tables/parquet that has `*_ql-objective.parquet`
but no `*_ql-stream.parquet`. Existing ql-stream files are NEVER touched (owner-weeks
that already have one are skipped, whatever their origin). Only new files are created.

    python utils/ql_backfill_stream.py            # dry run: list what would be written
    python utils/ql_backfill_stream.py --apply    # write parquet + csv

Data_Tables is the live, SharePoint-synced tree behind Power BI - run --apply with the
pipeline stopped.
"""
import argparse
import glob
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pandas as pd

import pipeline_lib.config as cfg
from pipeline_lib.preaggregated_engine import derive_stream_from_objective


def find_missing():
    """[(owner, week, objective_parquet_path)] for every owner-week lacking ql-stream."""
    pattern = os.path.join(cfg.QL_PARQUET_DIR_PATH, "*", "*", "*_ql-objective.parquet")
    missing = []
    for objective_path in sorted(glob.glob(pattern)):
        week_dir = os.path.dirname(objective_path)
        week = os.path.basename(week_dir)
        owner = os.path.basename(os.path.dirname(week_dir))
        stream_path = os.path.join(week_dir, f"{owner}_{week}_ql-stream.parquet")
        if not os.path.exists(stream_path):
            missing.append((owner, week, objective_path))
    return missing


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--apply", action="store_true", help="actually write the files (default: dry run)")
    args = parser.parse_args()

    missing = find_missing()
    print(f"QL parquet root : {cfg.QL_PARQUET_DIR_PATH}")
    print(f"Owner-weeks with ql-objective but no ql-stream: {len(missing)}")
    if not missing:
        return

    by_owner = {}
    for owner, week, _ in missing:
        by_owner.setdefault(owner, []).append(week)
    for owner, weeks in sorted(by_owner.items()):
        print(f"  {owner}: {len(weeks)} week(s) ({min(weeks)} .. {max(weeks)})")

    if not args.apply:
        print("\nDry run - nothing written. Re-run with --apply to create the files.")
        return

    # Lazy: ql_sync loads the masterfile and queue at import time.
    from pipeline_lib.ql_sync import write_ql_table

    written = 0
    for owner, week, objective_path in missing:
        objective_df = pd.read_parquet(objective_path)
        # Origin of the derived table follows the source: an objective row the module
        # declared or the engine rolled up both yield a "preaggregated_rollup" stream
        # (it's derived, not declared, either way) - same as build_ladder().
        stream_df = derive_stream_from_objective(objective_df)
        write_ql_table(stream_df, owner, week, "stream", data_origin="preaggregated_rollup")
        written += 1
        print(f"  wrote {owner}_{week}_ql-stream ({len(stream_df)} row(s))")

    print(f"\nDone: {written} ql-stream table(s) written (parquet + csv).")


if __name__ == "__main__":
    main()
